//! Messages that wait for the plan's reset (`plan_wait`): on every program that the module runs, and
//! on hosts with and without a holder, whose starts take different ways.

use super::stand_in::binding_as;
use super::{owner, worker_plan, Binding, Fixture, SendRecord};
use crate::routing::{tests::Fake, CallFailure, Relay};
use crate::runner::host::{ModelUnavailable, ANTIGRAVITY, CLAUDE_CODE, OPENCODE2, PI};
use serde_json::{json, Value};
use std::sync::{atomic::Ordering::SeqCst, Arc};

#[path = "tests_plan_wait/wait_causes.rs"]
mod wait_causes;

const RESET: u64 = 2_000_000;
/// The next look of a waiting chat comes within this time.
const LOOK: u64 = 60_000;
const EMAIL: &str = "person@example.invalid";

struct Rig {
    f: Fixture,
    binding: Binding,
    reference: String,
    router: Arc<Fake>,
}

impl Rig {
    /// A chat on `harness` with one finished turn, whose plan is used up since then.
    async fn new(harness: &'static str, held: bool) -> Self {
        let f = crate::runner::stand_in::fixture_for(harness);
        f.host.held.store(held, SeqCst);
        let mut binding = owner();
        binding.identity = subc_protocol::BindIdentity::new(harness, "s1");
        let reference = binding.session_ref().unwrap();
        let router = Fake::new();
        *router.capabilities.lock().unwrap() = Some(["pool_block_runner".to_owned()].into());
        let this = Self {
            f,
            binding,
            reference,
            router,
        };
        this.attach();
        let mut first = json!({"send_id":"first", "prompt":"first", "plan":worker_plan()});
        first["plan"]["model"] = model("model-a");
        if harness == OPENCODE2 {
            first["plan"]["senders"] = json!([{"module":"sender","idle_start":true}]);
        }
        this.call("session.send", first).await;
        this.f.handover_finished(&this.reference).await;
        this.answered("first").await;
        this.says(json!({"blocked":true, "retry_after_secs":900, "resets_at_ms":RESET}));
        this
    }

    fn attach(&self) {
        self.f.runner.set_routing(Relay::new(self.router.clone()));
        self.f.runner.set_plan_waits(true);
    }

    fn restart(&mut self) {
        self.f.restart();
        self.attach();
    }

    fn says(&self, answer: Value) {
        *self.router.pool_block.lock().unwrap() = Ok(answer);
    }

    fn model_problem(&self, why: Option<ModelUnavailable>) {
        let mut availability = self.f.host.unavailable_models.lock().unwrap();
        let key = ("anthropic".to_owned(), "model-a".to_owned());
        if let Some(why) = why {
            availability.insert(key, why);
        } else {
            availability.remove(&key);
        }
    }

    fn signed_out(&self) {
        self.model_problem(Some(ModelUnavailable::SignInEnded {
            on: Some(EMAIL.into()),
        }));
    }

    async fn call(&self, method: &str, params: Value) -> Value {
        let answer = self.f.call(&self.binding, method, params).await;
        answer.unwrap_or_else(|refusal| panic!("{method}: {refusal:?}"))
    }

    /// Send `id`, which waits for the plan, and let the runner do all that it can.
    async fn send(&self, id: &str) {
        let send = json!({"send_id":id, "prompt":id, "wait_for_account":true});
        self.call("session.send", send).await;
        self.settle().await;
    }

    /// The program answers `id`, and the turn ends. The stand-in writes its rows as OpenCode 2
    /// does. The other programs' readers find no end of a turn in them, so it is stored here.
    async fn answered(&self, id: &str) {
        self.f.host.answer(&self.f.host.only(), "finished");
        self.f.observe(&self.reference).await;
        let run = self.status(id).await["run_id"].clone();
        let store = &self.f.runner.store;
        store
            .write(&self.reference, |tx| {
                let mut run = tx.run::<super::RunRecord>(run.as_str().unwrap())?.unwrap();
                if !run.terminal() {
                    run.state = "completed".into();
                    run.ended_at = Some(self.f.clock.load(SeqCst));
                    tx.put_run(&run.run_id, &run)?;
                }
                Ok(())
            })
            .unwrap();
    }

    async fn settle(&self) {
        self.f.handover_finished(&self.reference).await;
        self.f.runner.sweep().await;
        self.f.runner.sweep().await;
    }

    async fn after(&self, ms: u64) {
        self.f.clock.fetch_add(ms, SeqCst);
        self.settle().await;
    }

    async fn status(&self, id: &str) -> Value {
        self.call("session.send_status", json!({"send_id":id}))
            .await
    }

    /// Which of the messages the program got, in its order.
    fn given(&self) -> Vec<&'static str> {
        // A program that was started again has the rows of the one before.
        let running = self.f.host.only();
        let sessions = self.f.host.sessions.lock().unwrap();
        let rows = sessions[&running].rows.iter();
        rows.filter_map(|row| {
            ["first", "second", "third"]
                .into_iter()
                .find(|id| row["text"] == *id)
        })
        .collect()
    }

    fn asked(&self) -> Vec<String> {
        let calls = self.router.calls.lock().unwrap();
        let asked = calls
            .iter()
            .filter(|(_, method, _)| method == "route.pool_block");
        asked
            .map(|(_, _, params)| params["model"].as_str().unwrap().to_owned())
            .collect()
    }
}

fn model(name: &str) -> Value {
    json!({"provider":"anthropic", "model":name})
}

fn legacy_waits() -> Value {
    json!({"party":"runner", "reason":"account_limit", "since_ms":1_000_000, "next_ms":RESET})
}

fn waits() -> Value {
    let mut wait = legacy_waits();
    wait["causes"] = json!([{"code":"waits_for_plan","group":"wait","module":"llm-runner","started":"no",
        "values":{"provider":{"id":"anthropic"},"until":RESET}}]);
    wait
}

fn legacy_auth_wait() -> Value {
    json!({"party":"person", "reason":"auth_required", "since_ms":1_000_000,
        "person":{"action":"sign_in","on":EMAIL}})
}

fn auth_wait() -> Value {
    let mut wait = legacy_auth_wait();
    wait["causes"] = json!([{"code":"waits_for_sign_in","group":"sign_in","module":"llm-runner","started":"no",
        "values":{"provider":{"id":"anthropic"}}}]);
    wait
}

const EVERY: [(&str, bool); 5] = [
    (OPENCODE2, false),
    (OPENCODE2, true),
    (PI, true),
    (CLAUDE_CODE, false),
    (ANTIGRAVITY, false),
];

/// The program doesn't get the message before the reset, and gets it once then.
#[tokio::test]
async fn session_hold_keeps_an_accepted_send_from_asking_the_plan_router() {
    let rig = Rig::new(OPENCODE2, false).await;
    rig.send("second").await;
    assert_eq!(rig.asked().len(), 1);
    rig.f.runner.set_session_holds(true);
    rig.call("session.hold", json!({"on":true,"rev":1})).await;
    rig.says(json!({"blocked":false}));
    rig.after(LOOK * 2).await;
    assert_eq!(rig.asked().len(), 1);
    assert_eq!(rig.given(), ["first"]);
    assert!(rig
        .call("session.head", json!({}))
        .await
        .get("waiting_send")
        .is_none());
    assert_eq!(
        rig.status("second").await["send_awaits"]["reason"],
        "session_hold"
    );
    rig.call("session.hold", json!({"on":false,"rev":2})).await;
    rig.settle().await;
    assert_eq!(rig.asked().len(), 2);
    assert_eq!(rig.given(), ["first", "second"]);
}

#[tokio::test]
async fn a_message_waits_for_the_plans_reset_and_goes_out_by_itself() {
    for (harness, held) in EVERY {
        let rig = Rig::new(harness, held).await;
        rig.send("second").await;
        assert_eq!(rig.given(), ["first"], "{harness} {held}");
        let status = rig.status("second").await;
        assert_eq!(status["state"], "pending", "{harness} {held}");
        assert_eq!(status["send_awaits"], waits(), "{harness} {held}");
        assert_eq!(rig.asked(), ["model-a"], "{harness} {held}");
        // The other programs' readers can't read the stand-in's rows, which the head needs.
        if harness == OPENCODE2 {
            let head = rig.call("session.head", json!({})).await;
            assert_ne!(head["last_run_state"]["state"], "paused", "{held}");
        }

        // It isn't looked at all the time, and a look that finds the limit changes nothing.
        rig.after(1_000).await;
        assert_eq!(rig.asked().len(), 1, "{harness} {held}");
        rig.after(LOOK).await;
        assert_eq!(rig.asked().len(), 2, "{harness} {held}");
        assert_eq!(rig.status("second").await["send_awaits"], waits());

        rig.says(json!({"blocked":false}));
        rig.after(LOOK).await;
        assert_eq!(rig.given(), ["first", "second"], "{harness} {held}");
        rig.after(LOOK).await;
        assert_eq!(rig.given(), ["first", "second"], "{harness} {held}");
        assert!(rig.status("second").await.get("send_awaits").is_none());
    }
}

/// While nobody can say whether the limit is over, a message that waits goes on waiting: right
/// after a restart, routing isn't there yet. One that doesn't wait yet isn't held back by that.
#[tokio::test]
async fn a_wait_survives_a_restart_and_an_absent_router() {
    for (harness, held) in EVERY {
        let mut rig = Rig::new(harness, held).await;
        rig.send("second").await;
        rig.router.unreachable.store(true, SeqCst);
        rig.restart();
        rig.after(1_000).await;
        rig.after(LOOK).await;
        assert_eq!(rig.given(), ["first"], "{harness} {held}");
        assert_eq!(rig.status("second").await["send_awaits"], waits());
        rig.router.unreachable.store(false, SeqCst);
        *rig.router.pool_block.lock().unwrap() = Err(CallFailure::Unreadable);
        rig.after(LOOK).await;
        assert_eq!(rig.given(), ["first"], "{harness} {held}");
        rig.says(json!({"blocked":false}));
        rig.after(LOOK).await;
        assert_eq!(rig.given(), ["first", "second"], "{harness} {held}");

        let rig = Rig::new(harness, held).await;
        *rig.router.pool_block.lock().unwrap() = Err(CallFailure::Unreachable);
        rig.send("second").await;
        assert_eq!(rig.given(), ["first", "second"], "{harness} {held}");
    }
}

#[tokio::test]
async fn an_unanswered_reset_does_not_make_the_runner_poll_in_a_tight_loop() {
    let rig = Rig::new(OPENCODE2, false).await;
    rig.send("second").await;
    *rig.router.pool_block.lock().unwrap() = Err(CallFailure::Unreadable);
    rig.after(1_000_000).await;
    let asked = rig.asked().len();
    assert_eq!(asked, 2);
    rig.settle().await;
    assert_eq!(rig.asked().len(), asked);
    assert_eq!(rig.status("second").await["send_awaits"], waits());
    rig.after(crate::runner::plan_wait::UNANSWERED_MS).await;
    assert_eq!(rig.asked().len(), asked + 1);
}

/// Neither a router from before the question nor a computer without one holds a message back, and
/// nor does the limit when the sender doesn't ask for the wait.
#[tokio::test]
async fn what_cannot_be_asked_or_is_not_wanted_does_not_wait() {
    for (harness, held) in EVERY {
        for case in ["old router", "no router", "not wanted"] {
            let rig = Rig::new(harness, held).await;
            match case {
                "old router" => *rig.router.capabilities.lock().unwrap() = Some([].into()),
                "no router" => *rig.router.module.lock().unwrap() = None,
                _ => {}
            }
            let mut send = json!({"send_id":"second", "prompt":"second"});
            if case != "not wanted" {
                send["wait_for_account"] = json!(true);
            }
            rig.call("session.send", send).await;
            rig.settle().await;
            assert_eq!(rig.given(), ["first", "second"], "{harness} {held} {case}");
            assert!(rig.asked().is_empty(), "{harness} {held} {case}");
        }
    }
}

/// Later messages wait behind the first one and keep their order. One of them is a reason to look
/// at once.
#[tokio::test]
async fn later_messages_keep_their_place_and_a_new_one_is_a_reason_to_look() {
    for (harness, held) in EVERY {
        let rig = Rig::new(harness, held).await;
        rig.send("second").await;
        let before = rig.asked().len();
        rig.send("third").await;
        assert!(rig.asked().len() > before, "{harness} {held}");
        assert_eq!(rig.given(), ["first"], "{harness} {held}");
        assert!(rig.status("third").await.get("send_awaits").is_none());

        rig.says(json!({"blocked":false}));
        rig.after(LOOK).await;
        assert_eq!(rig.given(), ["first", "second"], "{harness} {held}");
        rig.answered("second").await;
        rig.after(LOOK).await;
        assert_eq!(
            rig.given(),
            ["first", "second", "third"],
            "{harness} {held}"
        );
    }
}

/// The person gives the chat another model: the message goes out on that one, at once.
#[tokio::test]
async fn another_model_ends_the_wait() {
    for (harness, held) in EVERY {
        let rig = Rig::new(harness, held).await;
        rig.send("second").await;
        rig.says(json!({"blocked":false}));
        let mut plan = worker_plan();
        plan["model"] = model("model-b");
        let refresh = json!({"plan":plan, "policy":"immediately", "generation":2});
        rig.call("session.refresh", refresh).await;
        rig.after(1_000).await;
        assert_eq!(rig.given(), ["first", "second"], "{harness} {held}");
        assert_eq!(rig.asked().last().unwrap(), "model-b", "{harness} {held}");
        let run = rig.status("second").await["run_id"].clone();
        let store = &rig.f.runner.store;
        let run = store
            .read(&rig.reference, |tx| {
                tx.run::<super::RunRecord>(run.as_str().unwrap())
            })
            .unwrap()
            .unwrap();
        assert_eq!(run.model.unwrap().model, "model-b", "{harness} {held}");
    }
}

#[tokio::test]
async fn a_message_with_its_own_model_does_not_follow_the_chat() {
    let rig = Rig::new(OPENCODE2, false).await;
    let send = json!({"send_id":"second", "prompt":"second", "model":model("model-a"),
        "wait_for_account":true});
    rig.call("session.send", send).await;
    let mut plan = worker_plan();
    plan["model"] = model("model-b");
    plan["senders"] = json!([{"module":"sender","idle_start":true}]);
    rig.call(
        "session.refresh",
        json!({"plan":plan, "policy":"immediately", "generation":2}),
    )
    .await;
    rig.settle().await;
    assert_eq!(rig.asked().last().unwrap(), "model-a");
    assert_eq!(rig.status("second").await["send_awaits"], waits());
    assert_eq!(rig.given(), ["first"]);
}

/// The person takes the message back while it waits, or its own time runs out.
#[tokio::test]
async fn a_message_taken_back_or_out_of_time_never_goes_out() {
    for (harness, held) in EVERY {
        let rig = Rig::new(harness, held).await;
        rig.send("second").await;
        let status = rig.status("second").await;
        let id = &status["submission_id"];
        let back = rig
            .call("session.retract", json!({"submission_id":id}))
            .await;
        assert_eq!(back, "retracted", "{harness} {held}");
        rig.says(json!({"blocked":false}));
        rig.after(LOOK).await;
        assert_eq!(rig.given(), ["first"], "{harness} {held}");
        rig.send("third").await;
        assert_eq!(rig.given(), ["first", "third"], "{harness} {held}");

        let rig = Rig::new(harness, held).await;
        let send = json!({"send_id":"second", "prompt":"second", "wait_for_account":true,
            "delivery":["idle_start"], "expires_at_ms":1_030_000});
        rig.call("session.send", send).await;
        rig.settle().await;
        assert_eq!(rig.status("second").await["send_awaits"], waits());
        rig.after(LOOK).await;
        assert_eq!(
            rig.status("second").await,
            json!({"state":"expired","causes":[
                {"code":"message_expired","group":"other","module":"llm-runner","started":"no"}
            ]})
        );
        rig.says(json!({"blocked":false}));
        rig.after(LOOK).await;
        assert_eq!(rig.given(), ["first"], "{harness} {held}");
    }
}

/// Only the sender can set a deadline on a message waiting for its account.
#[tokio::test]
async fn a_wait_can_last_more_than_two_weeks() {
    let rig = Rig::new(OPENCODE2, true).await;
    rig.send("second").await;
    {
        let held = rig.f.runner.lock(&rig.reference).await;
        rig.f
            .runner
            .host_waiting(&rig.reference, Some("host_unreachable"))
            .unwrap();
        drop(held);
    }
    let stored = rig
        .f
        .runner
        .store
        .snapshot(&rig.reference, crate::runner::plan_wait::waiting)
        .unwrap()
        .unwrap();
    assert!(
        stored.host_wait.is_none(),
        "a missing host cannot set a deadline on an account wait"
    );
    rig.after(15 * 24 * 3_600_000).await;
    let status = rig.status("second").await;
    assert_eq!(status["state"], "pending");
    assert_eq!(status["send_awaits"]["since_ms"], 1_000_000);
    rig.says(json!({"blocked":false}));
    rig.after(LOOK).await;
    assert_eq!(rig.given(), ["first", "second"]);
}

/// A runner that doesn't offer the wait refuses the member instead of ignoring it.
#[tokio::test]
async fn the_member_is_refused_while_it_is_not_offered() {
    let rig = Rig::new(OPENCODE2, true).await;
    let send = |value: Value| json!({"send_id":"second", "prompt":"x", "wait_for_account":value});
    for (offered, value) in [
        (false, json!(true)),
        (true, json!("yes")),
        (true, json!(null)),
        (true, json!(false)),
    ] {
        rig.f.runner.set_plan_waits(offered);
        let refused = rig.f.call(&rig.binding, "session.send", send(value)).await;
        let refused = refused.unwrap_err();
        assert_eq!(refused.code, "invalid_params");
        assert_eq!(refused.detail, Some(json!({"field":"wait_for_account"})));
    }
    let key = json!(["prefrontal-core", "second"]).to_string();
    let store = &rig.f.runner.store;
    let send = store.read(&rig.reference, |tx| tx.send::<SendRecord>(&key));
    assert!(send.unwrap().is_none());
}

#[tokio::test]
async fn an_account_wait_needs_the_senders_id() {
    let rig = Rig::new(OPENCODE2, false).await;
    let refusal = rig
        .f
        .call(
            &rig.binding,
            "session.send",
            json!({
                "prompt":"second", "wait_for_account":true,
            }),
        )
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "invalid_params");
    assert_eq!(refusal.detail, Some(json!({"field":"send_id"})));
}

#[tokio::test]
async fn replay_keeps_the_first_account_wait_choice() {
    for waits in [true, false] {
        let rig = Rig::new(OPENCODE2, false).await;
        let plain = json!({"send_id":"second", "prompt":"second"});
        let mut opted = plain.clone();
        opted["wait_for_account"] = json!(true);
        let (first, replay) = if waits {
            (opted, plain)
        } else {
            (plain, opted)
        };
        let original = rig.call("session.send", first).await;
        rig.settle().await;
        let reply = rig.call("session.send", replay.clone()).await;
        assert_eq!(original["run_id"], reply["run_id"]);
        assert_eq!(reply, rig.status("second").await);
        assert_eq!(reply.get("send_awaits").is_some(), waits);
        let mut reused = replay;
        reused["prompt"] = json!("different");
        let refusal = rig
            .f
            .call(&rig.binding, "session.send", reused)
            .await
            .unwrap_err();
        assert_eq!(refusal.code, "send_id_reuse");
        assert_eq!(refusal.detail, Some(json!({"field":"prompt"})));
    }
}

#[tokio::test]
async fn an_ended_sign_in_is_refused_without_opt_in_and_waits_with_it() {
    for (harness, held) in EVERY {
        let rig = Rig::new(harness, held).await;
        let plain = json!({"send_id":"second", "prompt":"second"});
        rig.model_problem(Some(ModelUnavailable::NotSignedIn));
        let expected = rig
            .f
            .call(&rig.binding, "session.send", plain.clone())
            .await
            .unwrap_err();
        assert_eq!(expected.code, "provider_not_signed_in");
        rig.signed_out();
        let ended = rig
            .f
            .call(&rig.binding, "session.send", plain)
            .await
            .unwrap_err();
        let detail = |code| {
            json!({"provider":"anthropic","model":"model-a","causes":[{
                "code":code,"group":"sign_in","module":"llm-runner","started":"no",
                "values":{"provider":{"id":"anthropic"}}
            }]})
        };
        assert_eq!(json!(expected)["detail"], detail("no_sign_in"));
        assert_eq!(
            json!(ended),
            json!({"code":expected.code,"message":expected.message,
            "detail":detail("sign_in_ended")}),
            "{harness} {held}"
        );
        let reply = rig
            .call(
                "session.send",
                json!({"send_id":"second", "prompt":"second",
            "wait_for_account":true}),
            )
            .await;
        assert_eq!(reply["state"], "pending", "{harness} {held}: {reply}");
        assert_eq!(reply["send_awaits"], auth_wait(), "{harness} {held}");
        assert_eq!(rig.given(), ["first"]);
        assert!(rig.asked().is_empty());
        rig.model_problem(None);
        rig.says(json!({"blocked":false}));
        rig.f.runner.account_availability_changed();
        rig.settle().await;
        assert_eq!(rig.given(), ["first", "second"], "{harness} {held}");
    }
}

#[tokio::test]
async fn sign_in_wait_survives_restart_and_an_unreadable_vault() {
    let mut rig = Rig::new(OPENCODE2, false).await;
    rig.signed_out();
    rig.send("second").await;
    rig.f.host.unverified_model_login.store(true, SeqCst);
    rig.model_problem(None);
    rig.says(json!({"blocked":false}));
    rig.restart();
    rig.settle().await;
    assert_eq!(rig.status("second").await["send_awaits"], auth_wait());
    assert_eq!(rig.given(), ["first"]);
    rig.f.host.unverified_model_login.store(false, SeqCst);
    rig.after(crate::runner::plan_wait::UNANSWERED_MS).await;
    assert_eq!(rig.given(), ["first", "second"]);
}

#[tokio::test]
async fn a_removed_model_or_last_login_ends_the_wait_before_delivery() {
    for (problem, code) in [
        (ModelUnavailable::Unknown, "model_unknown"),
        (ModelUnavailable::NotSignedIn, "provider_not_signed_in"),
    ] {
        for signed_out in [false, true] {
            let rig = Rig::new(OPENCODE2, true).await;
            if signed_out {
                rig.signed_out();
            }
            rig.send("second").await;
            rig.model_problem(Some(problem.clone()));
            rig.after(LOOK).await;
            let status = rig.status("second").await;
            assert_eq!(status["state"], "not_delivered", "{status}");
            assert_eq!(status["reason"], "start_refused", "{status}");
            let run = rig
                .call("run.status", json!({"run_id":status["run_id"]}))
                .await;
            assert_eq!(run["error"]["provider_code"], code, "{run}");
            assert_eq!(rig.given(), ["first"]);
        }
    }
}

#[tokio::test]
async fn a_removed_model_is_refused_up_front_even_when_the_sign_in_can_be_renewed() {
    let rig = Rig::new(OPENCODE2, false).await;
    rig.signed_out();
    rig.f.runner.serves.replace(
        OPENCODE2,
        Some(vec![
            crate::runner::serves::all_models("anthropic").with_except(vec!["model-a".into()])
        ]),
    );
    let mut send = json!({"send_id":"second","prompt":"second"});
    let ordinary = rig
        .f
        .call(&rig.binding, "session.send", send.clone())
        .await
        .unwrap_err();
    assert_eq!(ordinary.code, "provider_not_signed_in");
    send["wait_for_account"] = json!(true);
    let refused = rig
        .f
        .call(&rig.binding, "session.send", send)
        .await
        .unwrap_err();
    assert_eq!(refused.code, "model_unknown");
    let status = rig
        .f
        .call(
            &rig.binding,
            "session.send_status",
            json!({"send_id":"second"}),
        )
        .await
        .unwrap_err();
    assert_eq!(status.code, "unknown_send");
}

#[tokio::test]
async fn a_send_keeps_its_place_behind_an_ended_sign_in() {
    for opts_in in [false, true] {
        let rig = Rig::new(OPENCODE2, false).await;
        rig.signed_out();
        rig.send("second").await;
        let mut third = json!({"send_id":"third", "prompt":"third"});
        if opts_in {
            third["wait_for_account"] = json!(true);
        }
        let reply = rig.call("session.send", third).await;
        assert_eq!(reply["state"], "pending");
        assert!(reply.get("send_awaits").is_none());
        assert_eq!(rig.given(), ["first"]);
        rig.model_problem(None);
        rig.says(json!({"blocked":false}));
        rig.after(LOOK).await;
        assert_eq!(rig.given(), ["first", "second"]);
        rig.answered("second").await;
        rig.settle().await;
        assert_eq!(rig.given(), ["first", "second", "third"]);
    }
}

#[tokio::test]
async fn a_second_observation_and_a_new_send_do_not_duplicate_or_pass_a_waiting_send() {
    for (harness, held) in EVERY {
        let rig = Rig::new(harness, held).await;
        rig.send("second").await;
        let offered = rig.f.host.delivery_offers.load(SeqCst);
        rig.says(json!({"blocked":false}));
        rig.f.runner.account_availability_changed();
        let (checking, resume) = rig.f.host.pause_model_login();
        let runner = rig.f.runner.clone();
        let first = tokio::spawn(async move { runner.sweep().await });
        tokio::time::timeout(std::time::Duration::from_secs(5), checking)
            .await
            .expect("the first account check should have started")
            .unwrap();
        assert_eq!(rig.given(), ["first"]);
        // Both must be able to acquire the chat lock while the first check is out at the host.
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let reply = rig
                .call("session.send", json!({"send_id":"third", "prompt":"third"}))
                .await;
            assert_ne!(reply["state"], "not_delivered");
            rig.f.observe(&rig.reference).await;
        })
        .await
        .expect("later work should not be locked out by the first check");
        resume.send(()).unwrap();
        first.await.unwrap();
        rig.settle().await;
        assert_eq!(rig.given(), ["first", "second"], "{harness} {held}");
        assert_eq!(
            rig.f.host.delivery_offers.load(SeqCst),
            offered + 1,
            "{harness} {held}"
        );
        rig.answered("second").await;
        rig.settle().await;
        assert_eq!(
            rig.given(),
            ["first", "second", "third"],
            "{harness} {held}"
        );
    }
}

fn send_notices(rig: &Rig) -> Vec<Value> {
    rig.f.store.with_read(|db| {
        let mut query = db.prepare("SELECT body FROM harness_fact_outbox WHERE event_name='send_state.prefrontal-core' ORDER BY seq")?;
        let bodies: Vec<String> = query.query_map([], |row| row.get(0))?.collect::<rusqlite::Result<_>>()?;
        Ok(bodies.into_iter().map(|body| serde_json::from_str::<Value>(&body).unwrap())
            .filter(|value| value["send_id"] == "second").collect())
    }).unwrap()
}

#[tokio::test]
async fn a_changed_account_wait_keeps_its_age_and_notifies_the_sender() {
    let rig = Rig::new(OPENCODE2, false).await;
    rig.send("second").await;
    assert_eq!(rig.status("second").await["send_awaits"], waits());
    let initial = send_notices(&rig);
    assert!(initial.len() >= 2, "pending, then waiting: {initial:?}");
    rig.signed_out();
    rig.f.clock.fetch_add(1, SeqCst);
    rig.f.runner.account_availability_changed();
    rig.settle().await;
    assert_eq!(rig.status("second").await["send_awaits"], auth_wait());
    let signed_out = send_notices(&rig);
    assert_eq!(signed_out.len(), initial.len() + 1);
    rig.after(LOOK).await;
    assert_eq!(
        send_notices(&rig),
        signed_out,
        "an unchanged wait is not news"
    );
    rig.model_problem(None);
    rig.f.runner.account_availability_changed();
    rig.settle().await;
    assert_eq!(rig.status("second").await["send_awaits"], waits());
    let limited = send_notices(&rig);
    assert_eq!(limited.len(), signed_out.len() + 1);
    rig.says(json!({"blocked":false}));
    rig.after(LOOK).await;
    assert!(rig.status("second").await.get("send_awaits").is_none());
    let after = send_notices(&rig);
    assert_eq!(
        after[limited.len()]["state"],
        "pending",
        "the wait cleared before hand-off: {after:?}"
    );
}

#[tokio::test]
async fn the_head_names_the_oldest_wait_without_leaking_its_account() {
    let rig = Rig::new(OPENCODE2, false).await;
    assert!(rig
        .call("session.head", json!({}))
        .await
        .get("waiting_send")
        .is_none());
    rig.signed_out();
    rig.send("second").await;
    rig.send("third").await;
    let head = rig.call("session.head", json!({})).await;
    let waiting = json!({"send_id":"second", "since_ms":1_000_000, "awaits":auth_wait()});
    assert_eq!(head["waiting_send"], waiting);
    assert_eq!(
        head["waiting_send"]["awaits"],
        rig.status("second").await["send_awaits"]
    );
    let reader = binding_as("sender");
    let later = rig
        .f
        .call(&reader, "session.head", json!({}))
        .await
        .unwrap();
    let mut redacted = waiting;
    redacted["awaits"]["person"]
        .as_object_mut()
        .unwrap()
        .remove("on");
    assert_eq!(later["waiting_send"], redacted);

    let mut flow = rig.binding.clone();
    flow.stamp.as_mut().unwrap().attributes.flow_id = Some("flow-1".into());
    let wrong = json!({"expect":{"incarnation":"another","history_version":0}});
    for (binding, sees) in [(&rig.binding, true), (&flow, false)] {
        let refusal = rig
            .f
            .call(binding, "session.release", wrong.clone())
            .await
            .unwrap_err();
        assert_eq!(refusal.code, "revision_changed");
        let detail = refusal.detail.unwrap();
        assert_eq!(detail["head"]["waiting_send"]["send_id"], "second");
        assert_eq!(
            detail
                .pointer("/head/waiting_send/awaits/person/on")
                .is_some(),
            sees
        );
    }

    rig.model_problem(None);
    rig.says(json!({"blocked":false}));
    rig.after(LOOK).await;
    assert!(rig
        .call("session.head", json!({}))
        .await
        .get("waiting_send")
        .is_none());
}

#[tokio::test]
async fn hold_hides_the_account_wait_then_restores_it_and_notifies_both_times() {
    let rig = Rig::new(OPENCODE2, false).await;
    rig.f.runner.set_session_holds(true);
    rig.signed_out();
    rig.send("second").await;
    let before = send_notices(&rig).len();
    rig.call("session.hold", json!({"on":true,"rev":1})).await;
    assert!(rig
        .call("session.head", json!({}))
        .await
        .get("waiting_send")
        .is_none());
    assert_eq!(
        rig.status("second").await["send_awaits"]["reason"],
        "session_hold"
    );
    assert_eq!(send_notices(&rig).len(), before + 1);
    rig.after(LOOK * 2).await;
    assert_eq!(rig.given(), ["first"]);
    rig.call("session.hold", json!({"on":false,"rev":2})).await;
    rig.settle().await;
    assert_eq!(
        rig.call("session.head", json!({})).await["waiting_send"]["awaits"],
        auth_wait()
    );
    assert_eq!(send_notices(&rig).len(), before + 2);
}

#[tokio::test]
async fn renewed_sign_in_does_not_start_a_turn_while_stop_all_runs() {
    let rig = Rig::new(OPENCODE2, false).await;
    rig.signed_out();
    rig.send("second").await;
    let stopping = rig
        .f
        .runner
        .stop_everything_turn(&rig.reference, "stop")
        .await;
    rig.model_problem(None);
    rig.says(json!({"blocked":false}));
    rig.f.runner.account_availability_changed();
    rig.settle().await;
    assert_eq!(rig.status("second").await["send_awaits"], auth_wait());
    assert_eq!(rig.given(), ["first"]);
    drop(stopping);
    rig.after(LOOK).await;
    assert_eq!(rig.given(), ["first", "second"]);
}

/// The rules that are served only once they are switched on: each harness's description names
/// them exactly then. The published v2 describe samples hold the descriptions with all of them.
#[tokio::test]
async fn the_switches_control_discovery_for_every_host() {
    const NEW: [&str; 4] = [
        "wait_for_account",
        "session_hold",
        "on_spend_limit",
        "turn_end_stamp",
    ];
    let vectors = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../thalamus-harness-module/test-vectors");
    for (harness, held) in EVERY {
        let rig = Rig::new(harness, held).await;
        let runner = &rig.f.runner;
        runner.set_plan_waits(false);
        let before = rig.call("role.describe", json!({})).await;
        for name in NEW {
            assert!(!before.to_string().contains(name), "{harness} {name}");
        }
        runner.set_plan_waits(true);
        runner.set_session_holds(true);
        runner.set_spend_limit_refusals(true);
        runner.set_turn_end_stamps(true);
        let switched = rig.call("role.describe", json!({})).await;
        cortexkit_role_llm_runner::describe::check_describe(&switched).unwrap();
        let mut rest = switched.clone();
        let take = |list: &mut Value, name: &str| {
            let list = list.as_array_mut().unwrap();
            let at = list.iter().position(|item| item == name).expect(name);
            list.remove(at);
        };
        for name in NEW {
            take(&mut rest["capabilities"], name);
        }
        take(&mut rest["majors"][0]["ops"], "session.hold");
        assert_eq!(rest, before, "{harness} {held}");
        if (harness, held) == (OPENCODE2, true) {
            continue; // The same description as without a holder.
        }
        // Versions 2 to 6 are published; keep testing those exact bytes. Version 2 came
        // before causes and the reminder, version 3 before the head's word about its backup,
        // version 4 before the send that a run's start names, version 5 before a subscription
        // could go without the live words, version 6 before the outline. Version 7 is the
        // whole answer.
        let whole = rig.call("role.describe", json!({})).await;
        let mut without_outline = whole.clone();
        take(&mut without_outline["capabilities"], "session_outline");
        take(&mut without_outline["majors"][0]["ops"], "session.outline");
        let mut without_lanes = without_outline.clone();
        take(&mut without_lanes["capabilities"], "subscribe_lanes");
        let mut without_cause = without_lanes.clone();
        take(&mut without_cause["capabilities"], "run_cause");
        let mut without_backup = without_cause.clone();
        take(&mut without_backup["capabilities"], "head_backup");
        let mut earlier = super::causes::without_causes_for_test(
            super::answer_check::without_for_test(rig.call("role.describe", json!({}))),
        )
        .await;
        take(&mut earlier["capabilities"], "head_backup");
        take(&mut earlier["capabilities"], "run_cause");
        take(&mut earlier["capabilities"], "subscribe_lanes");
        take(&mut earlier["capabilities"], "session_outline");
        take(&mut earlier["majors"][0]["ops"], "session.outline");
        for (version, mut published) in [
            ("v2", earlier),
            ("v3", without_backup),
            ("v4", without_cause),
            ("v5", without_lanes),
            ("v6", without_outline),
            ("v7", whole),
        ] {
            let folder = vectors.join(format!("thalamus-new-rules-describe-{version}"));
            let file = folder.join(format!("{harness}.json"));
            // The version is that of the build that was recorded.
            if let Ok(old) = std::fs::read_to_string(&file) {
                let old: Value = serde_json::from_str(&old).unwrap();
                published["implementation_version"] = old["implementation_version"].clone();
            }
            let recorded = serde_json::to_string_pretty(&published).unwrap() + "\n";
            let stored = std::fs::read_to_string(&file).unwrap_or_default();
            if std::env::var_os("THALAMUS_RECORD_NEW_RULES").is_none() {
                assert_eq!(recorded, stored, "{harness} {version}");
            } else if recorded != stored {
                std::fs::create_dir_all(&folder).unwrap();
                std::fs::write(file, recorded).unwrap();
            }
        }
    }
}

#[tokio::test]
async fn wait_for_account_recorded_reader_sequence() {
    // Three whole chats in one future: a build without optimization needs more than a test
    // thread's stack for it when it stands in the frame.
    super::causes::without_causes_for_test(Box::pin(wait_for_account_reader_sequence())).await;
}

async fn wait_for_account_reader_sequence() {
    let rig = Rig::new(OPENCODE2, false).await;
    let send = |id: &str| json!({"send_id":id,"prompt":id,"wait_for_account":true});
    let limited = rig.call("session.send", send("second")).await;
    let limited_status = rig.status("second").await;
    let mut limited_head = rig.call("session.head", json!({})).await;
    rig.signed_out();
    rig.after(LOOK).await;
    let auth_status = rig.status("second").await;
    let auth_reply = rig.call("session.send", send("second")).await;
    let mut auth_head = rig.call("session.head", json!({})).await;
    let incarnation = limited_head["incarnation"].as_str().unwrap();
    assert!(incarnation.starts_with("inc_"));
    assert_eq!(auth_head["incarnation"], incarnation);
    // Both reads belong to the same chat, but its incarnation is random across test runs.
    limited_head["incarnation"] = json!("inc_e5eae24ec0ec488780d5bd59f100e896");
    auth_head["incarnation"] = limited_head["incarnation"].clone();
    rig.model_problem(None);
    rig.says(json!({"blocked":false}));
    rig.after(LOOK).await;
    rig.answered("second").await;
    let delivered = rig.status("second").await;

    let rig = Rig::new(OPENCODE2, false).await;
    rig.signed_out();
    let mut expiring = send("second");
    expiring["delivery"] = json!(["idle_start"]);
    expiring["expires_at_ms"] = json!(1_005_000);
    let reply = rig.call("session.send", expiring).await;
    assert_eq!(reply["send_awaits"], legacy_auth_wait());
    rig.after(5_000).await;
    let expired = rig.status("second").await;

    let rig = Rig::new(OPENCODE2, false).await;
    rig.send("second").await;
    rig.model_problem(Some(ModelUnavailable::Unknown));
    rig.after(LOOK).await;
    let removed = rig.status("second").await;
    let cases = json!({
        "limit": {"send": limited, "status": limited_status, "head": limited_head},
        "sign_in": {"send": auth_reply, "status": auth_status, "head": auth_head},
        "delivered": delivered,
        "expired": expired,
        "model_removed": removed,
    });
    let recorded = serde_json::to_string_pretty(&cases).unwrap() + "\n";
    if std::env::var_os("THALAMUS_RECORD_WAIT_FOR_ACCOUNT").is_some() {
        print!("{recorded}");
    } else {
        assert_eq!(recorded, include_str!("../../../thalamus-harness-module/test-vectors/thalamus-wait-for-account-v1/cases.json"));
    }
}
