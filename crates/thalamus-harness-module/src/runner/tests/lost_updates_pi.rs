use crate::runner::stand_in::{FakeProvider, ProviderHandle};
use crate::runner::{Refusal, Runner};
use crate::RunnerAssembly;
use serde_json::json;
use std::sync::Arc;
/// What core answers at a Pi head's attach: the worker plan.
struct HeadPlan;

#[async_trait::async_trait]
impl crate::runner::plan::HeadPlanSource for HeadPlan {
    async fn plan(
        &self,
        _request: &crate::pi_head::OpenRequest,
    ) -> Result<crate::runner::plan::HeadPlan, Refusal> {
        let plan = crate::pi_head::open::tests::head_plan(false, false, false);
        Ok(crate::runner::plan::HeadPlan {
            plan: plan.as_object().unwrap().clone(),
            scope: crate::management::SessionScope {
                owner: subc_protocol::Principal::Reserved {
                    module_id: "core".into(),
                },
                scope_ref: "lost-updates-test".into(),
                epoch: 1,
                project_id: None,
            },
        })
    }
}

/// A Pi head's attach on `model`.
fn pi_attach(model: &str) -> crate::pi_head::OpenRequest {
    serde_json::from_value(json!({
        "session_id": "lost-updates-head",
        "session_file": crate::tests::absolute_path("/must-not-be-opened/session.jsonl"),
        "cwd": crate::tests::absolute_path("/project"), "pi_version": "1.4.0",
        "model": {"provider": "test", "id": model, "context_window": 1000,
            "max_output_tokens": 200}}))
    .unwrap()
}

/// A Pi that attaches again, on another model, records that model while another writer
/// holds the session's lock between reading the record and writing it back. The attach
/// waits for that lock, so the writer's write can't put back the model from before.
#[tokio::test]
async fn a_pi_head_attach_waits_for_a_writer_holding_the_sessions_lock() {
    use std::future::Future;
    let dir = tempfile::tempdir().unwrap();
    let (store, ledger) = crate::tests::open(&dir.path().join("store.db"));
    let host = Arc::new(crate::pi_head::PiHeadHost::new(ledger.clone()).unwrap());
    let provider = FakeProvider::with_modules(&["aft", "prefrontal-core"]);
    let runner = Runner::pi_heads_with(
        store.clone(),
        crate::high_water::test_handle(&store),
        ledger,
        host.clone(),
        Some(Arc::new(ProviderHandle(provider))),
    )
    .unwrap();
    let (reference, _) = runner
        .open_pi_head(&host, &HeadPlan, &pi_attach("first-model"))
        .await
        .unwrap();
    // A writer takes the session's lock and reads the record...
    let guard = runner.lock(&reference).await;
    let read = runner.session(&reference).unwrap().unwrap();
    // ...while Pi attaches again on another model...
    let again = pi_attach("second-model");
    let mut attach = Box::pin(runner.open_pi_head(&host, &HeadPlan, &again));
    let mut context = std::task::Context::from_waker(futures_util::task::noop_waker_ref());
    let early = attach.as_mut().poll(&mut context);
    // ...and the writer writes back what it read, then lets the lock go.
    runner
        .store
        .write(&reference, |tx| tx.put_session(&read, 1))
        .unwrap();
    drop(guard);
    let _ = match early {
        std::task::Poll::Ready(attached) => attached,
        std::task::Poll::Pending => attach.await,
    }
    .expect("reattach on the second model");
    let session = runner.session(&reference).unwrap().unwrap();
    assert_eq!(
        session.frozen.get("model"),
        Some(&json!({"provider": "test", "model": "second-model"})),
        "the attach's model was lost to a writer holding the session's lock"
    );
    assert_eq!(
        session.host_model.as_ref().map(|model| model.id.as_str()),
        Some("second-model")
    );
}
