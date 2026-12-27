use super::*;
use crate::routing::{tests::Fake, ForkAccountRequest, ForkAdmission};
use serde_json::Value;

#[tokio::test(start_paused = true)]
async fn account_release_unanswered_fork_does_not_leave_its_own_reservation() {
    let fake = Fake::new();
    *fake.capabilities.lock().unwrap() = Some([KIND.into()].into());
    *fake.answer.lock().unwrap() = Err(Value::Null);
    let relay = Relay::new(fake.clone());
    assert_eq!(
        relay
            .fork_account_for(ForkAccountRequest {
                fork_id: "fork",
                run_id: "attempt",
                head_session: "head",
                provider: "anthropic",
                model: "model",
                conversation_key: "fork-conversation",
                admission_id: "fork-admission",
                requested: None,
            })
            .await,
        ForkAdmission::Unavailable("unreachable")
    );
    let releases = || {
        fake.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, method, _)| method == METHOD)
            .map(|(_, _, body)| body.clone())
            .collect::<Vec<_>>()
    };
    let wait = |n| async move {
        let deadline = std::time::Instant::now() + TIMEOUT;
        while releases().len() < n {
            assert!(
                std::time::Instant::now() < deadline,
                "missing fork account release {n}"
            );
            tokio::task::yield_now().await;
        }
    };
    let expected = json!({"admission_id":"fork-admission"});
    wait(1).await;
    assert_eq!(releases().as_slice(), std::slice::from_ref(&expected));
    tokio::time::advance(TIMEOUT + std::time::Duration::from_millis(10)).await;
    wait(2).await;
    assert_eq!(releases(), [expected.clone(), expected]);
    assert!(!fake
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(|(_, method, _)| method == "route.account_observe"));
}
