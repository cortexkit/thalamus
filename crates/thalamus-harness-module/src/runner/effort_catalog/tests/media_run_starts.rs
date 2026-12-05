use super::*;
use crate::runner::plan_notes::RunStart;

const ROUTE: &str = "anthropic/claude-opus-5-5";

fn reads(fusiform: &Fusiform) -> usize {
    fusiform
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|call| call["name"] == "catalog.get")
        .count()
}

async fn reconcile(f: &stand_in::Fixture, reference: &str, start: RunStart) {
    f.runner
        .run_start_reconcile(reference, Some(ROUTE), None, start)
        .await
        .unwrap();
}

#[tokio::test]
async fn media_catalog_recovery_takes_effect_on_the_next_run() {
    let f = stand_in::fixture();
    let owner = stand_in::owner();
    let reference = owner.session_ref().unwrap();
    let fusiform = Arc::new(Fusiform::default());
    fusiform.down.store(true, Ordering::SeqCst);
    f.runner.set_effort_catalog(Catalog::new(fusiform.clone()));
    let first = start(&f).await;
    assert_eq!(f.runner.request_media_limits(&reference).await, None);

    *fusiform.media.lock().unwrap() = serde_json::Map::from_iter([(IMAGE_COUNT.into(), json!(3))]);
    fusiform.down.store(false, Ordering::SeqCst);
    reconcile(&f, &reference, RunStart::Runner).await;
    reconcile(&f, &reference, RunStart::Runner).await;
    assert_eq!(f.runner.request_media_limits(&reference).await, None);
    let unanswered = f.runner.session(&reference).unwrap().unwrap().serving_facts;
    assert_eq!(
        reads(&fusiform),
        1,
        "the first run has already tried this route"
    );

    f.host.answer(&f.host.only(), "first answer");
    f.observe(&reference).await;
    f.call(
        &owner,
        "session.send",
        json!({"prompt":"second", "send_id":"next",
            "model":{"provider":"anthropic", "model":"claude-opus-5-5"}}),
    )
    .await
    .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert_ne!(
        f.runner
            .request_run(&reference, &session)
            .unwrap()
            .unwrap()
            .run_id,
        first.run_id
    );
    reconcile(&f, &reference, RunStart::Runner).await;
    assert_eq!(
        f.runner.request_media_limits(&reference).await,
        Some(json!({"count":{"max":3}})),
        "the next run must use the recovered limits"
    );
    assert_eq!(reads(&fusiform), 2);
    assert!(
        unanswered.is_none(),
        "an outage must not create a frozen answer"
    );
}

#[tokio::test]
async fn media_catalog_answer_with_no_limits_is_not_read_again() {
    let f = stand_in::fixture();
    let reference = stand_in::owner().session_ref().unwrap();
    let fusiform = Arc::new(Fusiform::default());
    let catalog = Catalog::new(fusiform.clone());
    f.runner.set_effort_catalog(catalog.clone());
    start(&f).await;
    reconcile(&f, &reference, RunStart::Runner).await;
    assert_eq!(f.runner.request_media_limits(&reference).await, None);
    assert_eq!(reads(&fusiform), 1);

    *fusiform.media.lock().unwrap() = serde_json::Map::from_iter([(IMAGE_COUNT.into(), json!(7))]);
    fusiform.version.store(1, Ordering::SeqCst);
    catalog.poll().await;
    f.host.answer(&f.host.only(), "first answer");
    f.observe(&reference).await;
    reconcile(&f, &reference, RunStart::Host).await;
    assert_eq!(f.runner.request_media_limits(&reference).await, None);
    assert_eq!(reads(&fusiform), 1, "a successful empty answer is frozen");
}

#[tokio::test]
async fn media_catalog_change_does_not_replace_a_running_runs_limits() {
    let f = stand_in::fixture();
    let reference = stand_in::owner().session_ref().unwrap();
    let fusiform = Arc::new(Fusiform::default());
    *fusiform.media.lock().unwrap() = serde_json::Map::from_iter([(IMAGE_COUNT.into(), json!(2))]);
    let catalog = Catalog::new(fusiform.clone());
    f.runner.set_effort_catalog(catalog.clone());
    let run = start(&f).await;
    reconcile(&f, &reference, RunStart::Runner).await;
    assert_eq!(
        f.runner.request_media_limits(&reference).await,
        Some(json!({"count":{"max":2}}))
    );

    *fusiform.media.lock().unwrap() = serde_json::Map::from_iter([(IMAGE_COUNT.into(), json!(8))]);
    fusiform.version.store(1, Ordering::SeqCst);
    catalog.poll().await;
    for _ in 0..2 {
        assert_eq!(
            f.runner.request_media_limits(&reference).await,
            Some(json!({"count":{"max":2}}))
        );
    }
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(
        f.runner
            .request_run(&reference, &session)
            .unwrap()
            .unwrap()
            .run_id,
        run.run_id
    );
    assert_eq!(
        reads(&fusiform),
        1,
        "model requests never refresh their media limits"
    );
}

#[tokio::test]
async fn media_catalog_uses_the_actual_route_when_it_differs_from_preflight() {
    let f = stand_in::fixture();
    let reference = stand_in::owner().session_ref().unwrap();
    let fusiform = Arc::new(Fusiform::default());
    *fusiform.media.lock().unwrap() = serde_json::Map::from_iter([(IMAGE_COUNT.into(), json!(2))]);
    f.runner.set_effort_catalog(Catalog::new(fusiform.clone()));
    start(&f).await;

    *fusiform.media.lock().unwrap() = serde_json::Map::from_iter([(IMAGE_COUNT.into(), json!(8))]);
    for _ in 0..2 {
        f.runner
            .run_start_reconcile(
                &reference,
                Some("anthropic/claude-sonnet-5"),
                None,
                RunStart::Runner,
            )
            .await
            .unwrap();
        assert_eq!(
            f.runner.request_media_limits(&reference).await,
            Some(json!({"count":{"max":8}}))
        );
    }
    let calls = fusiform.calls.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .map(|call| call["arguments"]["model_id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["claude-opus-5-5", "claude-sonnet-5"]
    );
}

#[tokio::test]
async fn media_catalog_host_start_does_not_reuse_the_previous_runner_attempt() {
    let f = stand_in::fixture();
    let reference = stand_in::owner().session_ref().unwrap();
    let fusiform = Arc::new(Fusiform::default());
    fusiform.down.store(true, Ordering::SeqCst);
    f.runner.set_effort_catalog(Catalog::new(fusiform.clone()));
    let first = start(&f).await;
    assert_eq!(reads(&fusiform), 1);

    *fusiform.media.lock().unwrap() = serde_json::Map::from_iter([(IMAGE_COUNT.into(), json!(4))]);
    fusiform.down.store(false, Ordering::SeqCst);
    reconcile(&f, &reference, RunStart::Host).await;
    assert_eq!(
        f.runner.request_media_limits(&reference).await,
        Some(json!({"count":{"max":4}}))
    );
    assert_eq!(reads(&fusiform), 2);
    let session = f.runner.session(&reference).unwrap().unwrap();
    let recorded = f.runner.request_run(&reference, &session).unwrap().unwrap();
    assert_eq!(recorded.run_id, first.run_id);
    assert_eq!(recorded.effort_change_cache, Some(false));
}
