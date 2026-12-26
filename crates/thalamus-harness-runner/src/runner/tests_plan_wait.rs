//! Messages that wait for the plan's reset (`plan_wait`): on every program that the module runs, and
//! on hosts with and without a holder, whose starts take different ways.

use super::{owner, worker_plan, Binding, Fixture, SendRecord};
use crate::routing::{tests::Fake, CallFailure, Relay};
use crate::runner::host::{ANTIGRAVITY, CLAUDE_CODE, OPENCODE2, PI};
use serde_json::{json, Value};
use std::sync::{atomic::Ordering::SeqCst, Arc};

const RESET: u64 = 2_000_000;
/// The next look of a waiting chat comes within this time.
const LOOK: u64 = 60_000;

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

fn waits() -> Value {
    json!({"party":"runner", "reason":"account_limit", "since_ms":1_000_000, "next_ms":RESET})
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
        assert_eq!(rig.status("second").await, json!({"state":"expired"}));
        rig.says(json!({"blocked":false}));
        rig.after(LOOK).await;
        assert_eq!(rig.given(), ["first"], "{harness} {held}");
    }
}

/// After two weeks the wait ends with the cause, and the message is never sent.
#[tokio::test]
async fn a_wait_ends_after_two_weeks() {
    let rig = Rig::new(OPENCODE2, true).await;
    rig.send("second").await;
    rig.after(14 * 24 * 3_600_000).await;
    let status = rig.status("second").await;
    let run = json!({"run_id":status["run_id"]});
    let run = rig.call("run.status", run).await;
    assert_eq!(run["state"], "error", "{run}");
    assert_eq!(run["error"]["provider_code"], "account_limit_exhausted");
    rig.says(json!({"blocked":false}));
    rig.after(LOOK).await;
    assert_eq!(rig.given(), ["first"]);
}

/// A runner that doesn't offer the wait refuses the member instead of ignoring it.
#[tokio::test]
async fn the_member_is_refused_while_it_is_not_offered() {
    let rig = Rig::new(OPENCODE2, true).await;
    let send = |value: Value| json!({"send_id":"second", "prompt":"x", "wait_for_account":value});
    for (offered, value) in [(false, json!(true)), (true, json!("yes"))] {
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
