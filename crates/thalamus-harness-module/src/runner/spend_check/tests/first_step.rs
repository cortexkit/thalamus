//! The hold of a run covers its first request as routing priced it. The budget owner is asked
//! about that request again only when messages that came afterwards more than double it.
use super::*;
use crate::routing::PricedRequest;
use cortexkit_role_routing::capabilities::ACCOUNT_FIRST_STEP;

const PRICED: u64 = 1_000;

/// A run whose hold routing sized for a first request that costs [`PRICED`]. Its account was
/// asked for at the start, as for a program that must know it before it gets the message.
async fn priced_first_step(nanos: Option<u64>) -> (Rig, u64) {
    let rig = Rig::start_on(stand_in::owner(), false, true, |fake| {
        *fake.capabilities.lock().unwrap() = Some([ACCOUNT_FIRST_STEP.into()].into());
        let mut answer = fake.answer.lock().unwrap();
        answer.as_mut().unwrap()["budget_hold"]["first_step_nanos"] = json!(nanos);
    })
    .await;
    assert_eq!(rig.main("asked").await["choice"]["credential_id"], "key-a");
    let tokens = rig.fake.account_requests()[0]["request_input_tokens"].as_u64();
    let tokens = tokens.expect("the router was told how large the first request is");
    let hold = rig.stored().budget_hold.unwrap();
    let priced = nanos.map(|nanos| PricedRequest { tokens, nanos });
    assert_eq!(hold.first_step, priced);
    // Nothing was sent for that question yet.
    rig.rewrite(|run| run.spend_checks = None);
    (rig, tokens)
}

/// The gateways of Claude Code and Antigravity ask for the account at the request itself, and
/// give no id that a repeat of the question would bring again.
#[tokio::test(start_paused = true)]
async fn a_gateway_tells_the_router_how_large_the_first_request_is() {
    let mut owner = stand_in::owner();
    owner.identity.harness = crate::runner::host::CLAUDE_CODE.into();
    let rig = Rig::start_on(owner, false, true, |fake| {
        *fake.capabilities.lock().unwrap() = Some([ACCOUNT_FIRST_STEP.into()].into());
        let mut answer = fake.answer.lock().unwrap();
        answer.as_mut().unwrap()["budget_hold"]["first_step_nanos"] = json!(PRICED);
    })
    .await;
    rig.claude_admit(&super::claude_gate::digest("first"), false)
        .await;
    let [question] = rig.fake.account_requests().try_into().unwrap();
    assert_eq!(question["run_id"], rig.run, "{question}");
    let tokens = question["request_input_tokens"].as_u64();
    let priced = tokens.map(|tokens| PricedRequest {
        tokens,
        nanos: PRICED,
    });
    assert!(priced.is_some(), "{question}");
    assert_eq!(rig.stored().budget_hold.unwrap().first_step, priced);
}

async fn join(rig: &Rig, tokens: u64) {
    let prompt = "a".repeat(usize::try_from(tokens * 4).unwrap());
    let steer = json!({"send_id": "more", "prompt": prompt, "delivery": "steer"});
    let joined = rig.f.call(&rig.owner, "session.send", steer).await.unwrap();
    assert_eq!(joined["run_id"], rig.run, "{joined}");
}

#[tokio::test(start_paused = true)]
async fn a_first_request_of_about_the_priced_size_is_not_asked_about_again() {
    let (rig, tokens) = priced_first_step(Some(PRICED)).await;
    join(&rig, tokens).await;
    assert_eq!(rig.main("one").await["choice"]["credential_id"], "key-a");
    assert!(rig.calls("budget.verdict").is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_first_request_that_messages_more_than_doubled_is_asked_about_with_the_added_part() {
    let (rig, tokens) = priced_first_step(Some(PRICED)).await;
    // The first message and this one also share a token's rounding.
    let added = tokens + 1;
    join(&rig, added).await;
    assert_eq!(rig.main("one").await["choice"]["credential_id"], "key-a");
    let [verdict] = rig.calls("budget.verdict").try_into().unwrap();
    // The stand-in catalog's input costs two dollars per million tokens.
    // The hold reserves the priced part already.
    assert_eq!(verdict["est_cost_nanos"], added * 2_000);
    assert_eq!(verdict["hold_id"], "hold-a");

    // The second step is estimated from the first one's own usage, as always.
    rig.counted("step-one");
    assert_eq!(rig.main("two").await["choice"]["credential_id"], "key-a");
    let verdicts = rig.calls("budget.verdict");
    assert_eq!(verdicts.len(), 2);
    assert_eq!(verdicts[1]["est_cost_nanos"], 86_000);
}

/// The hold's amount was priced for the first sign-in, so on another one it covers nothing.
#[tokio::test(start_paused = true)]
async fn a_first_request_that_goes_to_another_sign_in_is_asked_about_whole() {
    let (rig, tokens) = priced_first_step(Some(PRICED)).await;
    assert_eq!(rig.main("one").await["choice"]["credential_id"], "key-a");
    // The same request again on the same sign-in is covered.
    assert_eq!(rig.main("one").await["choice"]["credential_id"], "key-a");
    assert!(rig.calls("budget.verdict").is_empty());

    let moved = rig.continuation_of("one").await;
    assert_eq!(moved["choice"]["credential_id"], "key-b", "{moved}");
    assert_eq!(rig.main("one").await["choice"]["credential_id"], "key-b");
    // The repeat puts the same question, as with any step.
    let [verdict, repeated] = rig.calls("budget.verdict").try_into().unwrap();
    assert_eq!(repeated, verdict);
    assert_eq!(verdict["credential_id"], "key-b");
    assert_eq!(verdict["est_cost_nanos"], tokens * 2_000);
    assert_eq!(verdict["hold_id"], "hold-a");
}

#[tokio::test(start_paused = true)]
async fn an_outgrown_first_request_pauses_at_the_limit_before_it_goes_out() {
    let (rig, tokens) = priced_first_step(Some(PRICED)).await;
    join(&rig, tokens + 1).await;
    *rig.fake.verdict_reply.lock().unwrap() = Ok(pending());
    assert_eq!(
        rig.main("one").await["refused"]["routing_code"],
        "spend_limit"
    );
    assert!(rig.stored().is_spend_paused());
}

#[tokio::test(start_paused = true)]
async fn a_router_that_priced_no_first_request_leaves_the_first_step_unasked() {
    let (rig, tokens) = priced_first_step(None).await;
    join(&rig, tokens + 10_000).await;
    assert_eq!(rig.main("one").await["choice"]["credential_id"], "key-a");
    assert!(rig.calls("budget.verdict").is_empty());
}
