use super::*;
use crate::runner::stand_in::{binding_as, fixture_for, owner, Fixture};
use crate::runner::tests::worker_plan;
use cortexkit_role_llm_runner::session_hold::MAX_REV;
use rusqlite::OptionalExtension;
use std::sync::atomic::Ordering::SeqCst;
use thalamus_harness::ledger::ReceiptState;

struct Chat {
    f: Fixture,
    owner: Binding,
    key: String,
}

impl Chat {
    async fn new(harness: &'static str) -> Self {
        let f = fixture_for(harness);
        let mut owner = owner();
        owner.identity = subc_protocol::BindIdentity::new(harness, "s1");
        let key = owner.session_ref().unwrap();
        let chat = Self { f, owner, key };
        let mut plan = worker_plan();
        plan["model"] = json!({"provider":"anthropic","model":"model-a"});
        chat.call(
            "session.send",
            json!({"send_id":"first","prompt":"first","plan":plan}),
        )
        .await;
        chat.f.handover_finished(&chat.key).await;
        chat.f.observe(&chat.key).await;
        chat.finish("first").await;
        chat
    }

    async fn call(&self, op: &str, params: Value) -> Value {
        self.f
            .call(&self.owner, op, params)
            .await
            .unwrap_or_else(|error| panic!("{op}: {error:?}"))
    }

    async fn hold(&self, on: bool, rev: u64) -> Value {
        self.call(OP, json!({"on":on,"rev":rev,"reason":"agent_asleep"}))
            .await
    }

    async fn send(&self, id: &str) -> Value {
        self.call("session.send", json!({"send_id":id,"prompt":id}))
            .await
    }

    async fn status(&self, id: &str) -> Value {
        self.call("session.send_status", json!({"send_id":id}))
            .await
    }

    /// How the head tells the waiting run `run`, which `run.status` must tell alike, and the
    /// session's newest logged status, too, once a change of the hold has `logged` one.
    async fn waits_as(&self, run: &Value, logged: bool) -> Value {
        let status = self.call("run.status", json!({"run_id": run})).await;
        let head = self.call("session.head", json!({})).await["last_run_state"].clone();
        assert_eq!(head["run_id"], *run);
        let told: Option<Value> = self
            .f
            .store
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT event FROM harness_runner_event
                     WHERE session_ref=?1 AND json_extract(event,'$.event')='run_status'
                     ORDER BY wal_seq DESC, sub_index DESC LIMIT 1",
                    [&self.key],
                    |row| row.get::<_, String>(0),
                )
                .optional()
            })
            .unwrap()
            .map(|event| serde_json::from_str(&event).unwrap());
        assert_eq!(told.is_some(), logged, "{told:?}");
        for member in ["state", "reason", "awaits"] {
            assert_eq!(status.get(member), head.get(member), "{status}\n{head}");
            if let Some(told) = &told {
                assert_eq!(told.get(member), head.get(member), "{told}\n{head}");
            }
        }
        status
    }

    async fn finish(&self, id: &str) {
        self.f.host.answer(&self.f.host.only(), "answer");
        self.f.observe(&self.key).await;
        // The stand-in's reply entries have the OpenCode shape. On other profiles
        // write the end that the real adapter's parser would have supplied.
        self.f
            .runner
            .store
            .write(&self.key, |tx| {
                let send: SendRecord = tx.send(&stored_id(id))?.unwrap();
                let mut run: RunRecord = tx.run(&send.run_id)?.unwrap();
                if !run.terminal() {
                    run.state = "completed".into();
                    run.ended_at = Some(self.f.runner.now());
                    tx.put_run(&run.run_id, &run)?;
                }
                Ok(())
            })
            .unwrap();
    }

    fn prompts(&self) -> Vec<String> {
        let sessions = self.f.host.sessions.lock().unwrap();
        sessions
            .values()
            .flat_map(|session| &session.rows)
            .filter(|row| row["type"] == "user")
            .map(|row| row["text"].as_str().unwrap().to_owned())
            .collect()
    }
}

fn stored_id(id: &str) -> String {
    json!(["prefrontal-core", id]).to_string()
}

#[tokio::test]
async fn hold_admission_is_owner_only_and_discovery_follows_the_switch() {
    let chat = Chat::new(host::PI).await;
    let named = |describe: Value| {
        let has = |list: &Value, name: &str| {
            let list = list.as_array().unwrap();
            list.iter().any(|entry| entry == name)
        };
        (
            has(&describe["capabilities"], "session_hold"),
            has(&describe["majors"][0]["ops"], OP),
        )
    };
    let describe = chat.call("role.describe", json!({})).await;
    assert_eq!(named(describe), (false, false));
    let request = json!({"on":true,"rev":1});
    let refused = chat
        .f
        .call(&chat.owner, OP, request.clone())
        .await
        .unwrap_err();
    assert_eq!(refused.detail, Some(json!({"field":"method"})));
    chat.f.runner.set_session_holds(true);
    let describe = chat.call("role.describe", json!({})).await;
    assert_eq!(named(describe), (true, true));

    let mut other = binding_as("other");
    other.identity = chat.owner.identity.clone();
    assert_eq!(
        chat.f
            .call(&other, OP, request.clone())
            .await
            .unwrap_err()
            .code,
        NOT_OWNER
    );
    for in_flow in [false, true] {
        let mut carried = chat.owner.clone();
        let attributes = &mut carried.stamp.as_mut().unwrap().attributes;
        if in_flow {
            attributes.flow_id = Some("flow".into());
        } else {
            attributes.run_id = Some("run".into());
        }
        assert_eq!(
            chat.f
                .call(&carried, OP, request.clone())
                .await
                .unwrap_err()
                .code,
            NOT_OWNER
        );
    }
    let mut missing = chat.owner.clone();
    missing.identity = subc_protocol::BindIdentity::new(host::PI, "missing");
    assert_eq!(
        chat.f
            .call(&missing, OP, request.clone())
            .await
            .unwrap_err()
            .code,
        NOT_FOUND
    );
    assert_eq!(
        chat.call(OP, request).await,
        json!({"on":true,"rev":1,"waiting":0})
    );
}

/// No later number could wake a chat that the highest one put to sleep.
#[tokio::test]
async fn the_highest_revision_only_wakes_and_a_higher_one_is_refused() {
    let chat = Chat::new(host::PI).await;
    chat.f.runner.set_session_holds(true);
    for (on, rev) in [(true, MAX_REV), (true, MAX_REV + 1), (false, MAX_REV + 1)] {
        let request = json!({"on": on, "rev": rev});
        let refusal = chat.f.call(&chat.owner, OP, request).await.unwrap_err();
        assert_eq!(refusal.code, "invalid_params");
        assert_eq!(refusal.detail.unwrap()["field"], "rev");
        assert_eq!(chat.hold(true, 0).await["on"], false);
    }
    assert_eq!(chat.hold(true, MAX_REV - 1).await["on"], true);
    assert_eq!(chat.hold(false, MAX_REV).await["on"], false);
}

/// An owner reads a session's hold with revision 0. Whatever its `on` says, nothing changes.
#[tokio::test]
async fn revision_zero_reads_the_hold_and_never_sets_one() {
    let chat = Chat::new(host::PI).await;
    chat.f.runner.set_session_holds(true);
    for on in [true, false] {
        let read = chat.hold(on, 0).await;
        assert_eq!(read, json!({"on": false, "rev": 0, "waiting": 0}));
    }
    assert!(!chat.f.runner.held(&chat.key));
    let held = chat.hold(true, 4).await;
    assert_eq!(chat.hold(false, 0).await, held);
    assert!(chat.f.runner.held(&chat.key));
}

#[tokio::test]
async fn holds_survive_restart_and_only_a_newer_revision_wakes_the_chat() {
    let mut chat = Chat::new(host::OPENCODE2).await;
    chat.f.runner.set_session_holds(true);
    chat.hold(true, 5).await;
    chat.f.restart_with(BTreeMap::new());
    assert!(chat.f.runner.held(&chat.key));
    chat.f.runner.set_session_holds(true);
    for rev in [4, 5] {
        assert_eq!(
            chat.hold(false, rev).await,
            json!({"on":true,"rev":5,"reason":"agent_asleep","waiting":0})
        );
    }
    assert_eq!(chat.hold(false, 6).await["on"], false);
    assert!(!chat.f.runner.held(&chat.key));
}

#[tokio::test]
async fn a_stale_session_write_cannot_clear_a_hold_but_ending_the_session_does() {
    let chat = Chat::new(host::OPENCODE2).await;
    let mut before = chat.f.runner.session(&chat.key).unwrap().unwrap();
    chat.f.runner.set_session_holds(true);
    chat.hold(true, 1).await;
    chat.f
        .runner
        .store
        .write(&chat.key, |tx| tx.put_session(&before, chat.f.runner.now()))
        .unwrap();
    assert!(chat.f.runner.held(&chat.key));
    assert_eq!(chat.hold(false, 1).await["on"], true);

    before.ended_reason = Some("scope_ended".into());
    chat.f
        .runner
        .store
        .write(&chat.key, |tx| tx.put_session(&before, chat.f.runner.now()))
        .unwrap();
    assert!(!chat.f.runner.held(&chat.key));
    assert!(chat
        .f
        .runner
        .session(&chat.key)
        .unwrap()
        .unwrap()
        .hold
        .is_none());
}

#[tokio::test]
async fn held_sends_wait_and_start_in_order() {
    for harness in [
        host::OPENCODE2,
        host::PI,
        host::CLAUDE_CODE,
        host::ANTIGRAVITY,
    ] {
        let chat = Chat::new(harness).await;
        chat.f.runner.set_session_holds(true);
        chat.hold(true, 1).await;
        chat.f.clock.fetch_add(50, SeqCst);
        let run = chat.send("second").await["run_id"].clone();
        chat.call(
            "session.send",
            json!({"send_id":"third","prompt":"third","delivery":["idle_start"]}),
        )
        .await;
        chat.f.handover_finished(&chat.key).await;
        chat.f.observe(&chat.key).await;
        assert_eq!(chat.prompts(), ["first"], "{harness}");
        let status = chat.status("second").await;
        let wait = json!({"party":"person","reason":"agent_asleep","since_ms":chat.f.runner.now()});
        let causes =
            json!([{"code":"chat_on_hold","group":"wait","module":"llm-runner","started":"no"}]);
        let mut send_wait = wait.clone();
        send_wait["causes"] = causes.clone();
        assert_eq!(status["send_awaits"], send_wait);
        if harness == host::OPENCODE2 {
            let run_status = chat.call("run.status", json!({"run_id": run})).await;
            assert_eq!(run_status["awaits"], wait);
            assert_eq!(run_status["causes"], causes);
        }
        RELEASE_OBSERVATION
            .scope(Default::default(), async {
                assert_eq!(chat.hold(false, 2).await["waiting"], 2);
                let observation = RELEASE_OBSERVATION
                    .with(|task| task.take().expect("release starts an observation"));
                observation.await.unwrap();
            })
            .await;
        chat.f.observe(&chat.key).await;
        assert_eq!(chat.prompts(), ["first", "second"], "{harness}");
        chat.finish("second").await;
        chat.f.observe(&chat.key).await;
        assert_eq!(chat.prompts(), ["first", "second", "third"], "{harness}");
    }
}

tokio::task_local! {
    static RELEASE_OBSERVATION: std::cell::Cell<Option<tokio::task::JoinHandle<()>>>;
}

pub(super) fn record_release_observation(observation: tokio::task::JoinHandle<()>) {
    let _ = RELEASE_OBSERVATION.try_with(|task| task.set(Some(observation)));
}

#[tokio::test]
async fn hold_committed_before_handover_leaves_the_receipt_accepted() {
    let chat = Chat::new(host::OPENCODE2).await;
    chat.f.runner.set_session_holds(true);
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (release, resume) = tokio::sync::oneshot::channel();
    *chat.f.host.pause_next_delivery.lock().unwrap() = Some((entered, resume));
    let run = chat.send("second").await["run_id"].clone();
    tokio::time::timeout(std::time::Duration::from_secs(5), waiting)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(chat.hold(true, 1).await["waiting"], 1);
    release.send(()).unwrap();
    chat.f.handover_finished(&chat.key).await;
    let send = chat
        .f
        .runner
        .store
        .snapshot(&chat.key, |tx| tx.send::<SendRecord>(&stored_id("second")))
        .unwrap()
        .unwrap();
    let receipt = chat
        .f
        .runner
        .receipts
        .record(&DeliveryId(send.delivery_id))
        .unwrap()
        .unwrap();
    assert_eq!(receipt.state, ReceiptState::Accepted);
    assert_eq!(chat.prompts(), ["first"]);
    assert_eq!(chat.status("second").await["run_id"], run);
    chat.hold(false, 2).await;
    chat.f.observe(&chat.key).await;
    assert_eq!(chat.prompts(), ["first", "second"]);
}

#[tokio::test]
async fn hold_after_handover_keeps_the_pending_run_visible_to_cancel() {
    let chat = Chat::new(host::OPENCODE2).await;
    chat.f.runner.set_session_holds(true);
    *chat.f.host.inbox_next_start.lock().unwrap() = true;
    let run = chat.send("second").await["run_id"].clone();
    chat.f.handover_finished(&chat.key).await;
    assert_eq!(chat.hold(true, 1).await["waiting"], 0);
    let status = chat.call("run.status", json!({"run_id": run})).await;
    assert!(status["awaits"].is_null(), "{status}");
    let interrupts = chat.f.host.session(|s| s.interrupts);
    assert_eq!(
        chat.call("run.cancel", json!({"run_id":run,"at":"now"}))
            .await,
        "ack"
    );
    assert_eq!(chat.f.host.session(|s| s.interrupts), interrupts + 1);
    assert_eq!(chat.prompts(), ["first"]);
}

#[tokio::test]
async fn a_steer_joins_a_turn_running_under_hold_but_cancel_does_not_start_the_queue() {
    let chat = Chat::new(host::OPENCODE2).await;
    chat.f.host.delivered_steers.store(true, SeqCst);
    chat.f.runner.set_session_holds(true);
    let run = chat.send("second").await["run_id"].clone();
    chat.f.handover_finished(&chat.key).await;
    chat.f.observe(&chat.key).await;
    chat.hold(true, 1).await;
    chat.call(
        "session.send",
        json!({"send_id":"steer","prompt":"steer","delivery":"steer"}),
    )
    .await;
    chat.call(
        "session.send",
        json!({"send_id":"third","prompt":"third","delivery":["idle_start"]}),
    )
    .await;
    chat.f.observe(&chat.key).await;
    let steer = chat.status("steer").await;
    assert_eq!(steer["run_id"], run, "{steer}");
    assert!(steer["send_awaits"].is_null(), "{steer}");
    assert_eq!(chat.prompts(), ["first", "second", "steer"]);
    chat.call("run.cancel", json!({"run_id": run, "at":"now"}))
        .await;
    chat.f.observe(&chat.key).await;
    assert_eq!(chat.status("third").await["state"], "pending");
    assert_eq!(chat.prompts(), ["first", "second", "steer"]);
}

#[tokio::test]
async fn hold_time_does_not_expire_a_cut_run_but_a_senders_deadline_still_passes() {
    let chat = Chat::new(host::OPENCODE2).await;
    chat.f.runner.set_session_holds(true);
    chat.f.runner.set_resume_after_restart(true);
    let run = chat.send("second").await["run_id"].clone();
    chat.f.handover_finished(&chat.key).await;
    chat.f.observe(&chat.key).await;
    chat.f.host.stop_turn(&chat.f.host.only());
    chat.f
        .runner
        .seal_session_restart(&chat.key, "host_exited")
        .await
        .unwrap();
    let cut = chat.waits_as(&run, false).await;
    assert_eq!(cut["awaits"]["reason"], "restart", "{cut}");
    chat.hold(true, 1).await;
    // The three answers about one run tell the same wait, and none keeps the restart's
    // `deadline_ms`.
    let held = chat.waits_as(&run, true).await;
    assert_eq!(held["awaits"]["reason"], "agent_asleep", "{held}");
    assert_eq!(held["awaits"]["party"], "person", "{held}");
    assert_eq!(held["reason"], cut["reason"]);
    assert!(held.get("deadline_ms").is_none(), "{held}");
    chat.call("session.send", json!({"send_id":"short","prompt":"short","delivery":["idle_start"],"expires_at_ms":chat.f.runner.now()+60_000})).await;
    chat.call(
        "session.send",
        json!({"send_id":"after","prompt":"after","delivery":["idle_start"]}),
    )
    .await;
    chat.f.handover_finished(&chat.key).await;
    chat.f
        .clock
        .fetch_add(restart::MAX_CHAT_PAUSE_MS + 60_000, SeqCst);
    chat.f.runner.sweep().await;
    assert_eq!(chat.status("short").await["state"], "expired");
    assert_eq!(
        chat.call("run.status", json!({"run_id":run})).await["awaits"]["reason"],
        "agent_asleep"
    );
    assert_eq!(chat.f.host.restart_offers.load(SeqCst), 0);
    assert_eq!(chat.hold(false, 2).await["waiting"], 2);
    let freed = chat.waits_as(&run, true).await;
    assert_eq!(freed["awaits"]["reason"], "restart", "{freed}");
    chat.f.runner.sweep().await;
    assert_eq!(chat.f.host.restart_offers.load(SeqCst), 1);
    assert_eq!(chat.prompts(), ["first", "second"]);
}

#[tokio::test]
async fn a_held_send_still_ends_at_its_recorded_host_deadline() {
    let chat = Chat::new(host::OPENCODE2).await;
    chat.f.runner.set_session_holds(true);
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (release, resume) = tokio::sync::oneshot::channel();
    *chat.f.host.pause_next_delivery.lock().unwrap() = Some((entered, resume));
    let run = chat.send("missing-host").await["run_id"].clone();
    tokio::time::timeout(std::time::Duration::from_secs(5), waiting)
        .await
        .unwrap()
        .unwrap();
    chat.f
        .runner
        .host_waiting(&chat.key, Some("host_unreachable"))
        .unwrap();
    let deadline = chat
        .f
        .runner
        .store
        .snapshot(&chat.key, |tx| {
            let send = tx.send::<SendRecord>(&stored_id("missing-host"))?.unwrap();
            Ok(send.host_wait.expect("a recorded host wait").ends_at())
        })
        .unwrap();

    chat.hold(true, 1).await;
    release.send(()).unwrap();
    chat.f.handover_finished(&chat.key).await;
    chat.f.clock.store(deadline - 1, SeqCst);
    chat.f.runner.sweep().await;
    let waiting = chat.status("missing-host").await;
    assert_eq!(
        waiting["send_awaits"]["reason"], "agent_asleep",
        "{waiting}"
    );
    chat.f.clock.store(deadline, SeqCst);
    chat.f.runner.sweep().await;
    let ended = chat.status("missing-host").await;
    assert_eq!(ended["state"], "not_delivered", "{ended}");
    assert_eq!(ended["reason"], "host_unavailable", "{ended}");
    assert_eq!(
        chat.call("run.status", json!({"run_id": run})).await["state"],
        "error"
    );
    chat.hold(false, 2).await;
    chat.f.observe(&chat.key).await;
    assert_eq!(chat.prompts(), ["first"]);
}

#[tokio::test]
async fn hold_goes_with_the_portable_session_to_a_second_store() {
    use crate::runner_snapshot::{self, Source};

    let chat = Chat::new(host::OPENCODE2).await;
    chat.f.runner.set_session_holds(true);
    chat.hold(true, 7).await;
    let source = Source {
        agent_id: "agent".into(),
        harness: host::OPENCODE2.into(),
        host_version: "1".into(),
    };
    chat.f
        .runner
        .store
        .write(&chat.key, |tx| {
            // The stand-in doesn't resolve output references after a turn.
            for (mid, _) in tx.owed_output_refs()? {
                tx.finish_output_ref_request(&mid)?;
            }
            Ok(())
        })
        .unwrap();
    let snapshot = chat
        .f
        .runner
        .move_snapshot_with_source_for_test(&chat.key, Some(source));
    let mut admitted = chat.f.runner.session(&chat.key).unwrap().unwrap();
    admitted.hold = None;
    let destination = fixture_for(host::OPENCODE2);
    destination
        .runner
        .store
        .write(&chat.key, |tx| {
            runner_snapshot::apply(tx.tx, &snapshot).unwrap();
            tx.put_session(&admitted, 1_000_000)?;
            assert!(runner_snapshot::take_pending(tx.tx, &chat.key).unwrap());
            Ok(())
        })
        .unwrap();
    assert!(destination.runner.held(&chat.key));
    destination.runner.set_session_holds(true);
    assert_eq!(
        destination
            .call(&chat.owner, OP, json!({"on":false,"rev":6}))
            .await
            .unwrap()["rev"],
        7
    );
}

#[tokio::test]
async fn held_plugin_cache_answers_turn_warming_off() {
    for harness in [host::OPENCODE2, host::PI] {
        let chat = Chat::new(harness).await;
        chat.f.runner.set_session_holds(true);
        chat.hold(true, 1).await;
        let mut answer = json!({});
        chat.f
            .runner
            .answer_run_cache(&chat.key, harness, &mut answer)
            .unwrap();
        assert_eq!(answer["cache"]["keep_warm"], "off");
        chat.hold(false, 2).await;
        chat.f
            .runner
            .answer_run_cache(&chat.key, harness, &mut answer)
            .unwrap();
        assert!(answer["cache"].is_null());
    }
}

const VECTORS: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../thalamus-harness-module/test-vectors/thalamus-session-hold-v1"
);

/// What a chat that its owner put to sleep answers, compared with the published set, or written
/// into the folder that `THALAMUS_SESSION_HOLD_SAMPLES` names.
#[tokio::test]
async fn the_published_samples_are_what_a_chat_on_hold_answers() {
    crate::runner::causes::without_causes_for_test(record_chat_on_hold()).await;
}

async fn record_chat_on_hold() {
    let mut samples = BTreeMap::new();
    let mut add = |name: &str, body: Value| {
        let text = serde_json::to_string_pretty(&body).unwrap() + "\n";
        samples.insert(format!("{name}.json"), text);
    };
    let chat = Chat::new(host::OPENCODE2).await;
    chat.f.runner.set_session_holds(true);
    add("hold-on.reply", chat.hold(true, 1).await);
    chat.f.clock.fetch_add(50, SeqCst);
    let sent = chat.send("second").await;
    chat.f.handover_finished(&chat.key).await;
    let run = json!({"run_id": sent["run_id"]});
    add("send.reply", sent);
    add("send-status.reply", chat.status("second").await);
    add("run-status.reply", chat.call("run.status", run).await);
    add("head.reply", chat.call("session.head", json!({})).await);
    add(
        "hold-again-with-an-older-rev.reply",
        chat.hold(false, 0).await,
    );
    add("hold-off.reply", chat.hold(false, 2).await);
    chat.f.observe(&chat.key).await;
    add("send-status-after.reply", chat.status("second").await);
    add(
        "head-after.reply",
        chat.call("session.head", json!({})).await,
    );

    let request = json!({"on": true, "rev": 3});
    let mut other = binding_as("other");
    other.identity = chat.owner.identity.clone();
    let refused = chat.f.call(&other, OP, request.clone()).await.unwrap_err();
    add("not-the-owner.refusal", json!(refused));
    let mut unknown = chat.owner.clone();
    unknown.identity = subc_protocol::BindIdentity::new(host::OPENCODE2, "unknown");
    let refused = chat.f.call(&unknown, OP, request).await.unwrap_err();
    add("unknown-chat.refusal", json!(refused));
    crate::runner::tests::check_samples(VECTORS, "THALAMUS_SESSION_HOLD_SAMPLES", samples);
}
