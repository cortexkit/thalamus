//! The first step of a newly picked model, and the way back to the earlier one.
use super::*;

fn picked() -> Option<StepModel> {
    Some(StepModel {
        model: "google/picked-model".into(),
        route_id: "picked-route".into(),
        trial: true,
    })
}

async fn fixture(replies: Vec<Reply>) -> Fixture {
    let fixture = Fixture::new(replies, IdentityRender).await;
    *fixture.services.model.lock().unwrap() = picked();
    fixture
}

fn sent_to(fixture: &Fixture) -> Vec<String> {
    let seen = fixture.upstream.seen.lock().unwrap();
    seen.iter()
        .map(|(_, body)| body["model"].as_str().unwrap().to_owned())
        .collect()
}

#[tokio::test]
async fn a_picked_model_takes_the_next_step_and_keeps_the_run() {
    let fixture = fixture(vec![success(), success()]).await;
    for _ in 0..2 {
        assert_eq!(fixture.generate(planner()).await.0, StatusCode::OK);
    }
    assert_eq!(sent_to(&fixture), ["picked-route", "picked-route"]);
    let model = fixture.services.model.lock().unwrap().clone();
    assert!(!model.unwrap().trial);
    assert!(fixture.services.model_refusals.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_picked_model_that_refuses_gives_the_step_back_to_the_earlier_one() {
    let refused = || error(StatusCode::BAD_REQUEST, "INVALID_ARGUMENT");
    let limited = || error(StatusCode::TOO_MANY_REQUESTS, "QUOTA_EXHAUSTED");
    for refusal in [refused(), limited()] {
        // The run was on its own model before, with an account for it.
        let fixture = Fixture::new(
            vec![success(), refusal, success(), success()],
            IdentityRender,
        )
        .await;
        assert_eq!(fixture.generate(planner()).await.0, StatusCode::OK);
        *fixture.services.model.lock().unwrap() = picked();
        for _ in 0..2 {
            assert_eq!(fixture.generate(planner()).await.0, StatusCode::OK);
        }
        assert_eq!(
            sent_to(&fixture),
            ["test-route", "picked-route", "test-route", "test-route"]
        );
        let given_up = fixture.services.model_refusals.lock().unwrap().clone();
        assert!(matches!(&given_up[..], [Some(_)]), "{given_up:?}");
        assert!(fixture.terminal.borrow().is_none(), "the run goes on");
        // The earlier model's account is asked for once.
        let ids = fixture.services.report_ids.lock().unwrap().clone();
        assert!(ids.iter().filter(|id| *id == "run").count() == 3, "{ids:?}");
        assert!(
            ids.iter().all(|id| id == "run" || id == "run:model-1"),
            "{ids:?}"
        );
    }
}

#[tokio::test]
async fn an_unknown_outcome_keeps_the_picked_model_and_ends_the_run_with_it() {
    let broken = || error(StatusCode::INTERNAL_SERVER_ERROR, "INTERNAL");
    let fixture = fixture((0..5).map(|_| broken()).collect()).await;
    assert_ne!(fixture.generate(planner()).await.0, StatusCode::OK);
    // One try and its three repeats: the earlier model could go on.
    assert_eq!(sent_to(&fixture).len(), 4);
    assert_eq!(*fixture.services.model_refusals.lock().unwrap(), [None]);
    assert!(fixture.terminal.borrow().is_some());
}
