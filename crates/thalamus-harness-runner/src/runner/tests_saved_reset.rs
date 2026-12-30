//! Runs that wait while a saved reset opens an account again: what a plugin is told, the
//! run's own account taken again, and the wait of a gateway whose request met the limit.
use super::*;
use crate::routing::{AccountEvent, Choice, RateLimited, ResetSource};
use crate::runner::routing::LimitedRequest;

/// How far ahead routing sets the time to ask again while a reset is being used.
const ASK_AGAIN_MS: u64 = 5_000;

fn full_until(at_ms: u64, waiting_for: Option<Value>) -> Value {
    let mut detail = json!({"reason": "concurrency_full", "reset_at_ms": at_ms});
    if let Some(what) = waiting_for {
        detail["waiting_for"] = what;
    }
    json!({"code": "no_route", "detail": detail})
}

fn hold_until(at_ms: u64, detail: Value) -> Value {
    json!({"kind": "hold", "routing_code": "account_pool_exhausted", "until_ms": at_ms,
        "detail": detail})
}

fn offer_of(account: &str, credential: &str, decision: &str) -> Value {
    json!({"kind": "offer", "account": account, "credential_id": credential,
        "decision_id": decision, "valid_until_ms": 4_000_000_000_000u64})
}

fn choice(account: &str, credential: &str) -> Choice {
    Choice {
        account_id: account.into(),
        credential_id: credential.into(),
        paid_credits: false,
        method: None,
        provider: None,
    }
}

fn waits(mut ask: Value) -> Value {
    ask["refusals"] = json!(true);
    ask["waits_for_capacity"] = json!(true);
    ask
}

/// Only the one known `waiting_for` is passed on. Every other answer, and the answer to a
/// plugin that doesn't wait, is what it was without the member.
#[tokio::test]
async fn a_saved_reset_is_named_to_a_waiting_plugin_and_nothing_else_changes() {
    let (f, _binding, session, fake) = started(false).await;
    let at = f.runner.now() + ASK_AGAIN_MS;
    let plain = json!({"code": "concurrency_full", "routing_code": "no_route",
        "resets_at_ms": at});
    let mut named = plain.clone();
    named["reason"] = json!("saved_reset");
    let mut final_answers = Vec::new();
    for (waiting_for, expected) in [
        (None, &plain),
        (Some(json!("saved_reset")), &named),
        (Some(json!("something_newer")), &plain),
        (Some(json!({"kind": "saved_reset"})), &plain),
    ] {
        *fake.answer.lock().unwrap() = Err(full_until(at, waiting_for));
        let reply = f
            .runner
            .route_account_reply(&session, &waits(question(true)))
            .await;
        assert_eq!(reply, json!({"choice": null, "refused": expected}));
        final_answers.push(
            f.runner
                .route_account_reply(&session, &question(true))
                .await,
        );
    }
    assert_eq!(
        final_answers[0]["refused"]["code"],
        "account_selection_final"
    );
    assert!(
        final_answers
            .iter()
            .all(|answer| *answer == final_answers[0]),
        "{final_answers:?}"
    );
}

/// Routing's own recorded answers, from the handler that serves them: the start of a turn
/// and the middle of a run reach a waiting plugin as the same wait.
#[tokio::test]
async fn routings_recorded_answers_reach_the_plugin_as_one_wait() {
    use sha2::{Digest, Sha256};
    let folder = std::path::Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../thalamus-harness-module/test-vectors/striatum-route-saved-reset-wait-v1"
    ));
    let manifest = std::fs::read_to_string(folder.join("SHA256SUMS")).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(&manifest)),
        "f457251133dd52d765e9e1925f04ddae1584cc2ed082266d717b552d9b9030d4"
    );
    let recorded = |name: &str| -> Value {
        let bytes = std::fs::read(folder.join(name)).unwrap();
        let line = format!("{:x}  {name}", Sha256::digest(&bytes));
        assert!(manifest.lines().any(|entry| entry == line), "{name}");
        serde_json::from_slice(&bytes).unwrap()
    };
    let (f, session, fake, _, _) = continuation_rig(false, true).await;
    exhausted(&f, &session, "a", "c", 1).await;
    *fake.answer.lock().unwrap() = Ok(recorded("account-continue.reply.json")["result"].clone());
    let middle = f
        .runner
        .route_account_reply(&session, &waits(continuation_ask()))
        .await;
    let asked = fake.account_requests().pop().unwrap();
    let theirs = recorded("account-continue.request.json");
    let members =
        |body: &Value| -> BTreeSet<String> { body.as_object().unwrap().keys().cloned().collect() };
    assert_eq!(members(&asked), members(&theirs["params"]));
    *fake.answer.lock().unwrap() = Err(recorded("account-for.reply.json"));
    let start = f
        .runner
        .route_account_reply(&session, &waits(question(true)))
        .await;
    for (reply, code) in [(middle, "account_pool_exhausted"), (start, "no_route")] {
        assert_eq!(
            reply["refused"],
            json!({"code": "concurrency_full", "routing_code": code,
                "resets_at_ms": 1_798_000_005_000u64, "reason": "saved_reset"})
        );
    }
}

/// In the middle of a turn a plugin that waits gets the same answer for a saved reset,
/// whichever form routing answers it in, and the run shows the wait. Other holds stay the
/// account's limit.
#[tokio::test]
async fn a_continued_run_waits_for_a_saved_reset_and_other_holds_stay_holds() {
    let (f, session, fake, _, _) = continuation_rig(false, true).await;
    let binding = crate::runner::tests::owner();
    let run = f.runner.active_run_id(&session).unwrap();
    exhausted(&f, &session, "a", "c", 1).await;
    let at = f.runner.now() + ASK_AGAIN_MS;
    let full = full_until(at, Some(json!("saved_reset")));
    let refusal = json!({"kind": "refuse", "routing_code": "no_route",
        "detail": full["detail"]});
    let limit = json!({"code": "account_limit_exhausted",
        "routing_code": "account_pool_exhausted", "retry_after_secs": 5.0});
    let wait = |code: &str| {
        json!({"code": "concurrency_full", "routing_code": code, "resets_at_ms": at,
            "reason": "saved_reset"})
    };
    for (answer, expected) in [
        (
            Ok(hold_until(at, json!({"waiting_for": "saved_reset"}))),
            wait("account_pool_exhausted"),
        ),
        (Ok(refusal), wait("no_route")),
        (Err(full), wait("no_route")),
        (Ok(hold_until(at, json!({}))), limit.clone()),
        (
            Ok(hold_until(at, json!({"waiting_for": "something_newer"}))),
            limit.clone(),
        ),
    ] {
        *fake.answer.lock().unwrap() = answer;
        let reply = f
            .runner
            .route_account_reply(&session, &waits(continuation_ask()))
            .await;
        assert_eq!(reply, json!({"choice": null, "refused": expected}));
        assert_eq!(fake.account_requests().last().unwrap()["mode"], "continue");
        let status = f
            .call(&binding, "run.status", json!({"run_id": run}))
            .await
            .unwrap();
        if expected["code"] == "concurrency_full" {
            assert_eq!(status["state"], "paused", "{status}");
            assert_eq!(status["awaits"]["reason"], "concurrency_full", "{status}");
            assert_eq!(status["awaits"]["next_ms"], at, "{status}");
            assert_eq!(status["awaits"].as_object().unwrap().len(), 4, "{status}");
        } else {
            assert_eq!(status["state"], "active", "{status}");
        }
    }
    // A plugin that doesn't wait is told the limit, as before.
    *fake.answer.lock().unwrap() = Ok(hold_until(at, json!({"waiting_for": "saved_reset"})));
    let reply = f
        .runner
        .route_account_reply(&session, &continuation_ask())
        .await;
    assert_eq!(reply, json!({"choice": null, "refused": limit}));
}

/// The login the run is on, offered again after its limit was set back: held once, under
/// its first admission, and in use again. Limits met by requests sent before the offer are
/// the one that was set back; a later request's limit counts.
#[tokio::test]
async fn the_runs_own_account_is_taken_again_and_late_reports_of_its_old_limit_are_not() {
    let (f, session, fake, store, admission) = continuation_rig(false, true).await;
    let run = f.runner.active_run_id(&session).unwrap();
    let relay = f.runner.store.routing.read().unwrap().clone().unwrap();
    let limit = |seq: u64, id: Option<&str>, started: Option<u64>, observed: Option<u64>| {
        report(
            seq,
            json!({"outcome": "exhausted", "account_id": "a", "credential_id": "c",
                "window": "5h", "request_id": id, "started_at_ms": started,
                "observed_at_ms": observed}),
        )
    };
    let first = f.runner.now();
    f.runner
        .route_account_reply(
            &session,
            &limit(1, Some("first-step"), Some(first), Some(first + 10)),
        )
        .await;
    assert!(relay.account_wait(&session, &run).is_some());
    let offered = first + 60_000;
    f.clock.store(offered, SeqCst);
    *fake.answer.lock().unwrap() = Ok(offer_of("a", "c", "d2"));
    let mut ask = waits(continuation_ask());
    ask["account_request_id"] = json!("second-step");
    let reply = f.runner.route_account_reply(&session, &ask).await;
    assert_eq!(reply["choice"]["credential_id"], "c", "{reply}");
    assert_eq!(reply["ask"], admission, "the run keeps its admission");

    let rows: Vec<(String, String, bool)> = store
        .with_read(|conn| {
            conn.prepare(
                "SELECT admission_id,account,limited FROM harness_runner_routing_admissions",
            )?
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?
            .collect()
        })
        .unwrap();
    let [(id, account, limited)] = &rows[..] else {
        panic!("the account must be held once: {rows:?}");
    };
    assert_eq!(*id, admission);
    assert!(!limited);
    let account: Value = serde_json::from_str(account).unwrap();
    assert_eq!(account["decision_id"], "d2");
    assert!(relay.account_wait(&session, &run).is_none());
    assert_eq!(
        kinds(&fake.observations(3).await),
        ["admission_started", LIMIT, "admission_started"]
    );

    let late = offered + 30;
    for (seq, id, started, observed) in [
        // Sent before the offer, refused after it.
        (2, Some("first-step"), Some(offered - 1), Some(late)),
        // Only the question it was asked under tells when.
        (3, Some("first-step"), None, Some(late)),
        // Only the time the limit was seen at tells when.
        (4, None, None, Some(offered - 1)),
    ] {
        f.runner
            .route_account_reply(&session, &limit(seq, id, started, observed))
            .await;
        assert!(
            relay.account_wait(&session, &run).is_none(),
            "report {seq} closed the account again"
        );
    }
    let asked = fake.account_requests().len();
    let next = f
        .runner
        .route_account_reply(&session, &account_for("third-step"))
        .await;
    assert_eq!(next, reply, "the run goes on with the account it was given");
    assert_eq!(fake.account_requests().len(), asked);

    f.runner
        .route_account_reply(
            &session,
            &limit(
                5,
                Some("second-step"),
                Some(offered + 30_000),
                Some(offered + 30_010),
            ),
        )
        .await;
    assert!(matches!(
        relay.account_wait(&session, &run),
        Some(AccountEvent::Limit { .. })
    ));
    assert_eq!(fake.observations(4).await[3]["kind"], LIMIT);
    fail(&f, &session, cut_stream()).await;
    // The failure the host ended the run with is told first, then the release.
    let ended = fake.observations(6).await;
    let released = kinds(&ended)
        .iter()
        .filter(|kind| **kind == "run_finished")
        .count();
    assert_eq!(released, 1, "the account is released once: {ended:?}");
}

/// An offer that mixes the run's login with another one names no login at all.
#[tokio::test]
async fn an_offer_equal_only_in_part_to_the_runs_own_login_stays_malformed() {
    let (f, session, fake, _, admission) = continuation_rig(false, true).await;
    exhausted(&f, &session, "a", "c", 1).await;
    for (account, credential) in [("a", "c2"), ("b", "c")] {
        *fake.answer.lock().unwrap() = Ok(offer_of(account, credential, "d2"));
        let reply = f
            .runner
            .route_account_reply(&session, &waits(continuation_ask()))
            .await;
        assert_eq!(reply, json!({"choice": null}), "{account}/{credential}");
    }
    let asks = fake.account_requests();
    assert_eq!(asks.len(), 3);
    assert_eq!(asks[2]["admission_id"], admission);
    assert_eq!(asks[2]["previous_decision_id"], "account-d1");
}

/// A person stops the run while its plugin waits: the plugin's next question is answered
/// with no account, and routing isn't asked again.
#[tokio::test]
async fn a_stopped_run_gets_no_account_after_its_wait() {
    let (f, session, fake, _, _) = continuation_rig(false, true).await;
    let binding = crate::runner::tests::owner();
    let run = f.runner.active_run_id(&session).unwrap();
    exhausted(&f, &session, "a", "c", 1).await;
    *fake.answer.lock().unwrap() = Ok(hold_until(
        f.runner.now() + ASK_AGAIN_MS,
        json!({"waiting_for": "saved_reset"}),
    ));
    let ask = waits(continuation_ask());
    f.runner.route_account_reply(&session, &ask).await;
    let asked = fake.account_requests().len();
    f.call(&binding, "run.cancel", json!({"run_id": run}))
        .await
        .unwrap();
    f.host.stop_turn(&f.host.only());
    f.observe(&session).await;
    let status = f
        .call(&binding, "run.status", json!({"run_id": run}))
        .await
        .unwrap();
    assert_eq!(status["state"], "cancelled", "{status}");
    assert!(status.get("awaits").is_none(), "{status}");
    let reply = f.runner.route_account_reply(&session, &ask).await;
    assert_eq!(reply["choice"], Value::Null, "{reply}");
    assert_eq!(fake.account_requests().len(), asked);
}

/// A run whose gateway sent a request on `a`/`c` and reported its limit. With `typed`,
/// routing takes continuation questions.
async fn limited_gateway(
    typed: bool,
) -> (crate::runner::stand_in::Fixture, String, String, Arc<Fake>) {
    let (f, _binding, session, fake) = started(false).await;
    if typed {
        *fake.capabilities.lock().unwrap() = Some([CONTINUE.into()].into());
    }
    *fake.answer.lock().unwrap() = Ok(json!({
        "account": {"account_id": "a", "credential_id": "c"},
        "reason": {"decision_id": "d1"}}));
    let admission = f
        .runner
        .admit_gateway_request(
            &session,
            "anthropic",
            "opus",
            None,
            None,
            Some("attempt-1"),
            true,
            std::future::pending::<()>(),
        )
        .await;
    assert_eq!(admission, Admission::Chosen(choice("a", "c")));
    let sent = f.runner.now();
    f.runner.rate_limited_for(
        &session,
        1,
        &RateLimited {
            account: choice("a", "c"),
            limit_window: Some("five_hour"),
            pool: None,
            resets_at: Some((sent + 3_600_000, ResetSource::Header)),
            headers: Default::default(),
        },
        Some("attempt-1"),
        Some(sent),
        Some(sent + 1),
    );
    let run = f.runner.active_run_id(&session).unwrap();
    (f, session, run, fake)
}

async fn after_limit(
    f: &crate::runner::stand_in::Fixture,
    session: &str,
    refused: &[Choice],
    abort: impl std::future::Future<Output = ()> + Send,
) -> Option<Choice> {
    f.runner
        .admit_after_limit(
            session,
            "anthropic",
            "opus",
            LimitedRequest {
                request_id: "attempt-2",
                refused,
                main: None,
                for_run: true,
            },
            abort,
        )
        .await
}

async fn paused(relay: &Relay, session: &str, run: &str) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while relay.capacity_pause(session, run).is_none() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the request never waited");
}

fn wait_for_reset(f: &crate::runner::stand_in::Fixture) -> crate::routing::tests::AccountAnswer {
    let at = f.runner.now() + ASK_AGAIN_MS;
    Box::new(move || Ok(hold_until(at, json!({"waiting_for": "saved_reset"}))))
}

/// Routing says "wait" for a minute and then offers the account that was set back, or
/// another one.
#[tokio::test]
async fn a_gateway_request_waits_twelve_times_and_goes_on_with_the_account_offered() {
    for (account, credential) in [("a", "c"), ("b", "c2")] {
        let (f, session, run, fake) = limited_gateway(true).await;
        let relay = f.runner.store.routing.read().unwrap().clone().unwrap();
        fake.account_script
            .lock()
            .unwrap()
            .extend((0..12).map(|_| wait_for_reset(&f)));
        *fake.answer.lock().unwrap() = Ok(offer_of(account, credential, "d2"));
        tokio::time::pause();
        let began = Instant::now();
        let chosen = after_limit(&f, &session, &[choice("a", "c")], std::future::pending()).await;
        let waited = began.elapsed();
        tokio::time::resume();
        assert_eq!(chosen, Some(choice(account, credential)));
        assert!(
            (Duration::from_secs(60)..Duration::from_secs(62)).contains(&waited),
            "{waited:?}"
        );
        let asks = fake.account_requests();
        assert_eq!(asks.len(), 14);
        let ids: BTreeSet<_> = asks[1..]
            .iter()
            .map(|ask| {
                assert_eq!(ask["mode"], "continue");
                assert_eq!(ask["admission_id"], asks[0]["admission_id"]);
                assert_eq!(ask["exhausted"]["limit_window"], "five_hour");
                ask["selection_id"].as_str().unwrap().to_owned()
            })
            .collect();
        assert_eq!(ids.len(), 13, "each question has a selection id of its own");
        assert!(relay.account_wait(&session, &run).is_none());
    }
}

/// When nothing opens, routing gives its normal refusal and the request isn't asked for
/// again. The run ends once, on the limit the provider reported.
#[tokio::test]
async fn a_gateway_request_that_waited_in_vain_ends_its_run_on_the_providers_limit() {
    let (f, session, run, fake) = limited_gateway(true).await;
    let binding = crate::runner::tests::owner();
    let reset = f.runner.now() + 3_600_000;
    let relay = f.runner.store.routing.read().unwrap().clone().unwrap();
    fake.account_script
        .lock()
        .unwrap()
        .extend((0..12).map(|_| wait_for_reset(&f)));
    *fake.answer.lock().unwrap() = Ok(json!({"kind": "refuse",
        "routing_code": "account_pool_exhausted", "detail": {"retry_after_s": 3_600}}));
    let own = [choice("a", "c")];
    let shown = async {
        paused(&relay, &session, &run).await;
        f.call(&binding, "run.status", json!({"run_id": run}))
            .await
            .unwrap()
    };
    tokio::time::pause();
    let (chosen, shown) = tokio::join!(
        after_limit(&f, &session, &own, std::future::pending()),
        shown
    );
    tokio::time::resume();
    assert_eq!(chosen, None);
    assert_eq!(shown["state"], "paused", "{shown}");
    assert_eq!(shown["awaits"]["reason"], "concurrency_full", "{shown}");
    assert!(shown["awaits"]["next_ms"].is_u64(), "{shown}");
    assert_eq!(fake.account_requests().len(), 14);
    let ended = fail(&f, &session, cut_stream()).await;
    let error = ended.error.unwrap();
    assert_eq!(error["provider_code"], "account_limit_exhausted", "{error}");
    assert_eq!(error["resets_at_ms"], reset, "{error}");
    assert_eq!(error["limit_window"], "five_hour", "{error}");
}

#[tokio::test]
async fn pool_reset_on_a_gateway_hold_does_not_replace_the_providers_own_reset() {
    let (f, session, run, fake) = limited_gateway(true).await;
    let own = [choice("a", "c")];
    let now = f.runner.now();
    let pool = json!({"accounts":3,"resets_at_ms":now+900_000,"limit_window":"seven_day"});
    let mut hold = hold_until(now + 120_000, json!({"pool_reset":{"accounts":9}}));
    hold["pool_reset"] = pool.clone();
    *fake.answer.lock().unwrap() = Ok(hold);
    assert!(after_limit(&f, &session, &own, std::future::pending())
        .await
        .is_none());
    let error = fail(&f, &session, cut_stream()).await.error.unwrap();
    assert_eq!(error["pool_reset"], pool, "{error}");
    assert_eq!(error["resets_at_ms"], now + 3_600_000);
    assert_eq!(error["limit_window"], "five_hour");
    let binding = crate::runner::tests::owner();
    for surface in ["run.status", "run.result", "session.head"] {
        let args = if surface == "session.head" {
            json!({})
        } else {
            json!({"run_id": run})
        };
        let answer = f.call(&binding, surface, args).await.unwrap();
        let field = if surface == "session.head" {
            "last_run_error"
        } else {
            "error"
        };
        assert_eq!(answer[field]["pool_reset"], pool);
        record_pool_read("gateway-hold", surface, &answer);
    }
}

/// An account that refused the request already is no answer to it unless routing first
/// said to wait for it. Another account is, also from a router that takes no continuation
/// questions.
#[tokio::test]
async fn a_gateway_request_never_goes_back_to_a_refusing_account_without_a_wait() {
    for typed in [true, false] {
        let answer = |account: &str, credential: &str| {
            Ok(if typed {
                offer_of(account, credential, "d2")
            } else {
                json!({"account": {"account_id": account, "credential_id": credential}})
            })
        };
        let (f, session, run, fake) = limited_gateway(typed).await;
        let relay = f.runner.store.routing.read().unwrap().clone().unwrap();
        let own = [choice("a", "c")];
        *fake.answer.lock().unwrap() = answer("a", "c");
        assert_eq!(
            after_limit(&f, &session, &own, std::future::pending()).await,
            None
        );
        assert!(
            matches!(
                relay.account_wait(&session, &run),
                Some(AccountEvent::Limit { .. })
            ),
            "the run must end on its account's limit"
        );
        // Nothing went out on the answer, so routing can give its place to somebody else. A
        // continued run keeps the admission that it was served under, until it ends.
        let mut count = 1;
        while !typed && fake.observations(count).await[count - 1]["terminal_reason"] != "not_sent" {
            count += 1;
        }

        let (f, session, _, fake) = limited_gateway(typed).await;
        *fake.answer.lock().unwrap() = answer("b", "c2");
        assert_eq!(
            after_limit(&f, &session, &own, std::future::pending()).await,
            Some(choice("b", "c2"))
        );
        assert_eq!(
            fake.account_requests()[1]["mode"] == "continue",
            typed,
            "{:?}",
            fake.account_requests()
        );
    }
}

/// The request's end (a person's stop closes it) ends the wait at once, with no account.
#[tokio::test]
async fn a_gateway_wait_ends_at_once_with_its_request() {
    let (f, session, run, fake) = limited_gateway(true).await;
    let relay = f.runner.store.routing.read().unwrap().clone().unwrap();
    fake.account_script
        .lock()
        .unwrap()
        .push_back(wait_for_reset(&f));
    let stop = Notify::new();
    let stopped = async {
        paused(&relay, &session, &run).await;
        stop.notify_one();
        Instant::now()
    };
    let own = [choice("a", "c")];
    tokio::time::pause();
    let (chosen, stopped_at) =
        tokio::join!(after_limit(&f, &session, &own, stop.notified()), stopped);
    let took = stopped_at.elapsed();
    tokio::time::resume();
    assert_eq!(chosen, None);
    assert!(took < Duration::from_secs(1), "{took:?}");
    assert_eq!(fake.account_requests().len(), 2);
}
