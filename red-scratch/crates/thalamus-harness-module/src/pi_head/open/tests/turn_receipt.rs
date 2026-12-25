//! A Pi head: a send that starts its own turn at once gets a turn receipt. Once its run
//! R has started, `session.send_status` and a repeated `session.send` answer
//! `delivered: {as: "turn", ref: R}`, while R runs and after it ended, also when Pi
//! finished the whole turn before the runner first read it.
use super::*;

/// The deliveries an idle send can name and still start its own turn at once.
fn immediate_starts() -> [Option<Value>; 4] {
    [
        None,
        Some(json!("queue")),
        Some(json!(["idle_start"])),
        Some(json!(["steer", "idle_start"])),
    ]
}

fn assert_turn(reply: &Value, state: &str, run: &Value, what: &str) {
    assert_eq!(reply["state"], state, "{what}: {reply}");
    assert_eq!(reply["run_id"], *run, "{what}: {reply}");
    assert_eq!(reply["delivered"]["as"], "turn", "{what}: {reply}");
    assert_eq!(reply["delivered"]["ref"], *run, "{what}: {reply}");
}

/// Core's send `send` on the adopted, idle Pi head `pi-one`, once Pi has been given its
/// prompt (`hello`). Answers core's binding and the session's reference.
async fn given(f: &Fixture, send: &Value) -> (crate::runner::Binding, String) {
    open_on_journal(f, "pi-one").await;
    let runner = f.endpoint.runner.clone();
    let core = head_binding("pi-one", "prefrontal-core");
    let plan = head_plan(false, false, false);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call_as(
        &runner,
        &core,
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.adopt refused: {refusal:?}"));
    let reply = call_as(&runner, &core, "session.send", send.clone())
        .await
        .unwrap_or_else(|refusal| panic!("session.send refused: {refusal:?}"));
    assert_eq!(reply["state"], "pending", "{reply}");
    assert!(reply.get("delivered").is_none(), "{reply}");
    let given = given_to_pi(f, 1).await;
    assert_eq!(given, [("prompt".to_owned(), "hello".to_owned())]);
    (core, reference("pi-one"))
}

async fn status(f: &Fixture, core: &crate::runner::Binding) -> Value {
    call_as(
        &f.endpoint.runner,
        core,
        "session.send_status",
        json!({"send_id": "starter"}),
    )
    .await
    .unwrap()
}

async fn repeated(f: &Fixture, core: &crate::runner::Binding, send: &Value) -> Value {
    call_as(&f.endpoint.runner, core, "session.send", send.clone())
        .await
        .unwrap()
}

/// Pi ends the running turn with its reply.
async fn answered(f: &Fixture, key: &str, at: u64) {
    store_entries(f, key, &[pi_reply("entry-reply", at)]).await;
    f.pi.emit(json!({"type": "agent_settled"}));
    f.pi.until_busy(Some(false)).await;
    f.endpoint.runner.host_reported(key).await;
}

#[tokio::test]
async fn a_pi_heads_idle_send_gets_a_turn_receipt_for_its_run() {
    for delivery in immediate_starts() {
        let f = fixture();
        let mut send = json!({"send_id": "starter", "prompt": "hello"});
        if let Some(delivery) = &delivery {
            send["delivery"] = delivery.clone();
        }
        let (core, key) = given(&f, &send).await;
        f.pi.emit(json!({"type": "agent_start"}));
        f.pi.until_busy(Some(true)).await;
        store_entries(&f, &key, &[pi_user("entry-user", 10, "hello")]).await;
        let started = status(&f, &core).await;
        let run = started["run_id"].clone();
        assert!(run.is_string(), "{delivery:?}: {started}");
        assert_turn(&started, "active", &run, "send_status while the run runs");
        let again = repeated(&f, &core, &send).await;
        assert_turn(
            &again,
            "active",
            &run,
            "a repeated session.send while the run runs",
        );
        answered(&f, &key, 20).await;
        let ended = run_end(&f.endpoint.runner, &core, &run).await;
        assert_eq!(ended["state"], "completed", "{delivery:?}: {ended}");
        let after = status(&f, &core).await;
        assert_turn(&after, "finished", &run, "send_status after the run ended");
        let again = repeated(&f, &core, &send).await;
        assert_turn(
            &again,
            "finished",
            &run,
            "a repeated session.send after the run ended",
        );
    }
}

/// Pi stores the prompt and its reply, and settles, before the runner reads any of it.
#[tokio::test]
async fn a_pi_turn_that_ended_before_the_runner_read_it_keeps_its_turn_receipt() {
    for delivery in immediate_starts() {
        let f = fixture();
        let mut send = json!({"send_id": "starter", "prompt": "hello"});
        if let Some(delivery) = &delivery {
            send["delivery"] = delivery.clone();
        }
        let (core, key) = given(&f, &send).await;
        f.pi.emit(json!({"type": "agent_start"}));
        f.pi.until_busy(Some(true)).await;
        store_entries(
            &f,
            &key,
            &[
                pi_user("entry-user", 10, "hello"),
                pi_reply("entry-reply", 20),
            ],
        )
        .await;
        f.pi.emit(json!({"type": "agent_settled"}));
        f.pi.until_busy(Some(false)).await;
        f.endpoint.runner.host_reported(&key).await;
        let after = status(&f, &core).await;
        let run = after["run_id"].clone();
        assert!(run.is_string(), "{delivery:?}: {after}");
        let ended = run_end(&f.endpoint.runner, &core, &run).await;
        assert_eq!(ended["state"], "completed", "{delivery:?}: {ended}");
        let after = status(&f, &core).await;
        assert_turn(&after, "finished", &run, "send_status after the run ended");
        let again = repeated(&f, &core, &send).await;
        assert_turn(
            &again,
            "finished",
            &run,
            "a repeated session.send after the run ended",
        );
    }
}
