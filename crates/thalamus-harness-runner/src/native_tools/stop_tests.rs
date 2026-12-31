//! What a provider hears when a call is stopped: whether a person did it, and before the
//! call's request is cut ([`super::super::stop`]).
use super::*;

/// How the stand-in provider takes a withdrawal.
#[derive(Clone, Copy, Default, PartialEq)]
pub(super) enum Withdrawing {
    #[default]
    Unknown,
    /// It refuses a member that it doesn't know.
    Strict,
    /// It refuses every one, for a reason of its own.
    Refuses,
    /// It never answers one.
    Silent,
    /// It ends the call that it withdraws, too.
    Ends,
}

/// The request of a call at its provider. Its end is kept with the requests.
pub(super) struct Open(Arc<Yielding>);

impl Open {
    pub(super) fn new(provider: &Arc<Yielding>) -> Self {
        Self(provider.clone())
    }
}

impl Drop for Open {
    fn drop(&mut self) {
        self.0
            .requests
            .lock()
            .unwrap()
            .push(json!({"name": "closed"}));
    }
}

pub(super) async fn withdraw(provider: &Yielding, body: &Value) -> Result<Value, Outcome> {
    let how = *provider.withdrawing.lock().unwrap();
    match how {
        Withdrawing::Unknown => Ok(json!({"answer": "unknown_call"})),
        Withdrawing::Strict if body["arguments"].get("reason").is_some() => {
            Err(Outcome::ProviderError {
                code: "invalid_request".into(),
                message: "unknown field".into(),
                detail: json!({"field": "arguments.reason", "reason": "unknown_field"}),
            })
        }
        Withdrawing::Strict => Ok(json!({"answer": "withdrawn"})),
        Withdrawing::Refuses => Err(Outcome::ProviderError {
            code: "invalid_request".into(),
            message: "malformed key".into(),
            detail: json!({"field": "arguments.call_key", "reason": "malformed"}),
        }),
        Withdrawing::Silent => std::future::pending().await,
        Withdrawing::Ends => {
            provider.end.send_replace(Some(false));
            tokio::time::sleep(Duration::from_millis(50)).await;
            Ok(json!({"answer": "withdrawn"}))
        }
    }
}

/// The provider's requests after the call's own, each withdrawal with its reason.
fn heard(provider: &Yielding) -> Vec<String> {
    let requests = provider.requests.lock().unwrap();
    requests
        .iter()
        .filter_map(|body| match body["name"].as_str()? {
            "closed" => Some("closed".to_owned()),
            "tool.withdraw" => Some(format!(
                "withdraw {} {}",
                body["arguments"]["call_key"].as_str()?,
                body["arguments"]["reason"].as_str().unwrap_or("-")
            )),
            _ => None,
        })
        .collect()
}

const TOLD: &str = "withdraw key person_stopped";

#[tokio::test(start_paused = true)]
async fn a_provider_hears_of_a_persons_stop_before_its_request_is_cut() {
    for (how, expected) in [
        (Withdrawing::Unknown, vec![TOLD, "closed"]),
        // An older provider that refuses the reason still hears the withdrawal.
        (Withdrawing::Strict, vec![TOLD, "withdraw key -", "closed"]),
        // Nothing is asked again when it's not the reason that it refuses.
        (Withdrawing::Refuses, vec![TOLD, "closed"]),
        (Withdrawing::Silent, vec![TOLD, "closed"]),
        (Withdrawing::Ends, vec![TOLD, "closed"]),
    ] {
        let rig = rig(Yielding::new(Answer::NotYieldable)).await;
        *rig.yielding.withdrawing.lock().unwrap() = how;
        let call = rig.start("key").await;
        rig.lane.cancel("key", Stop::Person).await;
        let ended = tokio::time::timeout(Duration::from_secs(3), call)
            .await
            .expect("the stop waited for a provider that doesn't answer")
            .unwrap();
        assert_eq!(ended, Outcome::Cancelled);
        assert_eq!(heard(&rig.yielding), expected);
    }
}

#[tokio::test(start_paused = true)]
async fn a_program_that_ends_a_call_cuts_its_request_without_a_reason() {
    let rig = rig(Yielding::new(Answer::NotYieldable)).await;
    let call = rig.start("key").await;
    rig.lane.cancel("key", Stop::Other).await;
    assert_eq!(call.await.unwrap(), Outcome::Cancelled);
    assert_eq!(heard(&rig.yielding), ["closed"]);
}

/// A chat that expires or gets another plan closes its lane.
#[tokio::test(start_paused = true)]
async fn a_lane_that_closes_says_of_no_call_that_a_person_stopped_it() {
    let rig = rig(Yielding::new(Answer::NotYieldable)).await;
    let call = rig.start("key").await;
    rig.lane.close().await;
    assert_eq!(call.await.unwrap(), Outcome::Cancelled);
    assert_eq!(heard(&rig.yielding), ["closed"]);
}

#[tokio::test(start_paused = true)]
async fn a_held_call_is_withdrawn_with_the_reason_only_for_a_persons_stop() {
    for (stop, withdrawals) in [
        (
            Stop::Person,
            vec!["withdraw key person_stopped", "withdraw key -"],
        ),
        (Stop::Other, vec!["withdraw key -"]),
    ] {
        let rig = rig(Yielding::new(Answer::NotYieldable)).await;
        *rig.yielding.withdrawing.lock().unwrap() = Withdrawing::Strict;
        let call = rig.start("key").await;
        rig.yielding.end.send_replace(Some(true));
        while !rig.log.held.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        rig.lane.cancel("key", stop).await;
        assert_eq!(call.await.unwrap(), Outcome::Cancelled);
        let heard = heard(&rig.yielding);
        assert_eq!(heard[0], "closed", "the held reply ends the request");
        assert_eq!(heard[1..], withdrawals);
    }
}
