//! Turn notes (`turn_system_cleared` delivery, or `turn_system` with `TURN_SYSTEM_CLEARED`
//! off, `runner::turn_notes`) on a Pi head: which sends go out as notes at a model
//! request, how each lands once and is listed on every later request, how the auth
//! plugin's reports end a note or teach the runner a model, and how a note shows to
//! readers. The sends are written to the store as admission leaves them, so each test
//! sets exactly the list, template and text it needs. A runner starts with the switch as
//! it ships (on); a test about the off setting turns it off on its own runner.
use crate::runner::delivery_describe_for;
use crate::runner::describe_opencode2_with;
use crate::runner::describe_pi_with;
use crate::runner::turn_notes;
use crate::runner::*;
use crate::RunnerAssembly;
use cortexkit_role_llm_runner::delivery_order::Mode;
use cortexkit_role_llm_runner::errors;
use serde_json::json;
use serde_json::Value;
use std::collections::BTreeMap;
use std::io::Write;
use std::sync::Arc;

struct Rig {
    _dir: tempfile::TempDir,
    _f: stand_in::Fixture,
    runner: Arc<Runner>,
    binding: Binding,
    reference: String,
    lineage: String,
    file: std::path::PathBuf,
    rows: usize,
}

fn user(id: &str, parent: Option<&str>, text: &str) -> Value {
    json!({"type": "message", "id": id, "parentId": parent, "timestamp": "2026-11-06T10:00:00.000Z",
        "message": {"role": "user", "content": [{"type": "text", "text": text}]}})
}

/// A reply that asked for one tool call, `call`.
fn calling(id: &str, parent: &str, call: &str) -> Value {
    json!({"type": "message", "id": id, "parentId": parent, "timestamp": "2026-11-06T10:00:01.000Z",
        "message": {"role": "assistant", "stopReason": "toolUse", "content": [
            {"type": "text", "text": "reading"},
            {"type": "toolCall", "id": call, "name": "read", "arguments": {}}]}})
}

fn result(id: &str, parent: &str, call: &str) -> Value {
    json!({"type": "message", "id": id, "parentId": parent, "timestamp": "2026-11-06T10:00:02.000Z",
        "message": {"role": "toolResult", "toolCallId": call, "toolName": "read",
            "content": [{"type": "text", "text": format!("{call} output")}], "isError": false}})
}

const MODEL: &str = "claude-opus-5-5";

impl Rig {
    /// A Pi head whose journal holds a prompt (e0), a reply calling `toolu_1` (e1) and
    /// that call's result (e2): its next model request sends that result for the first
    /// time.
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("session.jsonl");
        std::fs::write(
            &file,
            format!(
                "{}\n",
                json!({"type":"session","version":3,"id":"pi-notes","cwd":"/p"})
            ),
        )
        .unwrap();
        let f = stand_in::fixture();
        let owner = stand_in::owner();
        f.call(
            &owner,
            "session.send",
            json!({"prompt":"template","send_id":"template",
                "model":{"provider":"anthropic","model":"claude-opus-5"}}),
        )
        .await
        .unwrap();
        let mut session = f
            .runner
            .session(&owner.session_ref().unwrap())
            .unwrap()
            .unwrap();
        let mut binding = owner;
        binding.identity.harness = "pi".into();
        let reference = binding.session_ref().unwrap();
        session.harness = "pi".into();
        session.head = true;
        session.key = "pi-notes-host".into();
        session.lineage_generation = 1;
        session.lineage = crate::runner::lineage::lineage_id(&reference, 1);
        session.launch.session_ref = reference.clone();
        let locator = store::harness_content::ContentLocator::Pi {
            file: file.clone(),
            session: "pi-notes".into(),
        };
        f.runner
            .store
            .write(&reference, |tx| {
                tx.put_session(&session, 1_000_000)?;
                tx.put_content_locator(&locator)
            })
            .unwrap();
        let pi = Arc::new(crate::pi_head::PiHeadHost::new(f.ledger.clone()).unwrap());
        let tick = f.clock.clone();
        let runner = Runner::with_hosts_and_clock(
            f.store.clone(),
            crate::high_water::test_handle(&f.store),
            f.ledger.clone(),
            BTreeMap::from([("pi".into(), pi.clone() as Arc<dyn host::Host>)]),
            None,
            Arc::new(move || tick.load(std::sync::atomic::Ordering::SeqCst)),
        )
        .unwrap();
        pi.attach(
            &session.key,
            &reference,
            session.host.as_ref().unwrap().id.clone(),
            crate::pi_head::Model {
                model: session.host_model.clone().unwrap(),
                context_window: 200_000,
                max_output_tokens: Some(4096),
            },
        )
        .unwrap();
        let mut rig = Self {
            _dir: dir,
            _f: f,
            runner,
            binding,
            reference,
            lineage: session.lineage,
            file,
            rows: 0,
        };
        rig.append(&[
            user("e0", None, "read it"),
            calling("e1", "e0", "toolu_1"),
            result("e2", "e1", "toolu_1"),
        ]);
        rig
    }

    /// Pi stores `rows` and the extension hands them to the module.
    fn append(&mut self, rows: &[Value]) {
        let mut out = std::fs::OpenOptions::new()
            .append(true)
            .open(&self.file)
            .unwrap();
        for row in rows {
            writeln!(out, "{row}").unwrap();
        }
        let session = self.session();
        let first = self.rows;
        self.runner
            .store
            .write(&self.reference, |tx| {
                for (offset, row) in rows.iter().enumerate() {
                    tx.append_transcript(
                        &session,
                        &[store::transcript::NewEntry {
                            raw: &row.to_string(),
                            written_at: 1_793_440_800_000 + (first + offset) as u64 * 1000,
                            run_id: None,
                            delivered_as: None,
                            tag_rendered: false,
                        }],
                    )?;
                }
                Ok(())
            })
            .unwrap();
        self.rows += rows.len();
    }

    /// The model asked for `call` in reply `reply`, and Pi stored its result `answer`.
    fn tool_step(&mut self, reply: &str, call: &str, answer: &str) {
        let parent = format!("e{}", self.rows - 1);
        self.append(&[calling(reply, &parent, call), result(answer, reply, call)]);
    }

    fn session(&self) -> SessionRecord {
        self.runner.session(&self.reference).unwrap().unwrap()
    }

    /// A send as admission stores it, waiting for a boundary: from `notifier`, with
    /// delivery list `modes`, its text `text`, rendered from the plan template `reminder`
    /// when `template` says so.
    fn wait(&self, id: &str, modes: &[&str], template: bool, text: &str) {
        let template = template.then_some("reminder");
        let send: SendRecord = serde_json::from_value(json!({
            "send_id": id, "sender": "notifier", "lineage": self.lineage, "fields": {},
            "delivery": "", "run_id": format!("run-{id}"), "delivery_id": id,
            "state": "accepted", "first": false, "accepted_at": 1, "prompt": text,
            "ordered": {"modes": modes, "sender": "notifier", "dedupe_key": null,
                "expires_at_ms": null, "landed_as": null, "template": template},
        }))
        .unwrap();
        self.runner
            .store
            .write(&self.reference, |tx| tx.put_send(id, &send))
            .unwrap();
    }

    fn send(&self, id: &str) -> SendRecord {
        self.runner
            .store
            .read(&self.reference, |tx| tx.send::<SendRecord>(id))
            .unwrap()
            .unwrap()
    }

    fn landed_as(&self, id: &str) -> Option<Mode> {
        self.send(id).ordered.unwrap().landed_as
    }

    /// The key a send admitted through `session.send` with the caller's `send_id` is
    /// stored under: the runner keys every send it admits by its sender too.
    fn stored_key(&self, send_id: &str) -> String {
        let sends: Vec<SendRecord> = self
            .runner
            .store
            .read(&self.reference, |tx| tx.sends())
            .unwrap();
        sends
            .into_iter()
            .map(|send| send.send_id)
            .find(|key| key.ends_with(&format!("\"{send_id}\"]")))
            .unwrap_or_else(|| panic!("no send {send_id} was admitted"))
    }

    /// The auth plugin's report, as the routing accessor forwards it.
    async fn report(&self, report: Value) {
        let answer = self
            .runner
            .route_account(
                &self.reference,
                &json!({"op": "report", "sequence": 1, "report": report}),
            )
            .await;
        assert_eq!(answer, Value::Null);
    }

    async fn supported(&self, model: &str, supported: bool) {
        self.report(
            json!({"kind": "turn_notes_supported", "model": model, "supported": supported}),
        )
        .await;
    }

    /// One model request to `model`: its waiting sends land, and its answer is built as
    /// the Pi head's step answer is, for a session without a compaction plan.
    async fn request(&self, model: Option<&str>) -> Value {
        self.runner
            .land_request_rides(&self.reference, model)
            .await
            .unwrap();
        let mut answer = json!({});
        if let Some(rides) = self.runner.request_ride_plan(&self.reference).unwrap() {
            answer["ride_plan"] = serde_json::to_value(&rides).unwrap();
        }
        self.runner
            .answer_turn_notes(&self.reference, &mut answer, model)
            .unwrap();
        answer
    }

    async fn call(&self, method: &str, params: Value) -> Value {
        let body = serde_json::to_vec(&json!({"method": method, "params": params})).unwrap();
        let reply = self
            .runner
            .dispatch(&self.binding, &body)
            .await
            .unwrap_or_else(|refusal| panic!("{method} refused: {refusal:?}"));
        serde_json::from_str(&reply).unwrap()
    }
}

/// The send ids of the rides a request's plan appends to tool results.
fn rides(answer: &Value) -> Vec<String> {
    answer["ride_plan"]["items"]
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|item| item["parts"].as_array().cloned().unwrap_or_default())
        .flat_map(|part| part["rides"].as_array().cloned().unwrap_or_default())
        .map(|ride| ride["send_id"].as_str().unwrap_or_default().to_owned())
        .collect()
}

/// At a model request sending a tool result for the first time, a send whose list puts
/// `turn_system_cleared` first goes out as a note only when its text came from a plan
/// template, fits the auth plugin's limit, and the request's model was reported to take
/// notes. Otherwise its list falls through to the next mode possible there, and a list
/// with no other mode possible stays queued.
#[tokio::test]
async fn a_send_goes_out_as_a_note_only_on_a_model_reported_to_take_notes() {
    let limit = "n".repeat(turn_notes::MAX_TEXT_BYTES);
    let over = format!("{limit}n");
    // (case, reports, request model, list, template, text, how it went out)
    type Case<'a> = (
        &'a str,
        Vec<(&'a str, bool)>,
        Option<&'a str>,
        Vec<&'a str>,
        bool,
        &'a str,
        Option<Mode>,
    );
    let cases: Vec<Case> = vec![
        (
            "supported",
            vec![(MODEL, true)],
            Some(MODEL),
            vec!["turn_system_cleared", "tool_result"],
            true,
            "note",
            Some(Mode::TurnSystemCleared),
        ),
        (
            "only turn_system_cleared, supported",
            vec![(MODEL, true)],
            Some(MODEL),
            vec!["turn_system_cleared"],
            true,
            "note",
            Some(Mode::TurnSystemCleared),
        ),
        (
            "unknown model",
            vec![],
            Some(MODEL),
            vec!["turn_system_cleared", "tool_result"],
            true,
            "note",
            Some(Mode::ToolResult),
        ),
        (
            "unsupported model",
            vec![(MODEL, false)],
            Some(MODEL),
            vec!["turn_system_cleared", "tool_result"],
            true,
            "note",
            Some(Mode::ToolResult),
        ),
        (
            "supported, then not",
            vec![(MODEL, true), (MODEL, false)],
            Some(MODEL),
            vec!["turn_system_cleared", "tool_result"],
            true,
            "note",
            Some(Mode::ToolResult),
        ),
        (
            "another model supported",
            vec![("claude-sonnet-5-5", true)],
            Some(MODEL),
            vec!["turn_system_cleared", "tool_result"],
            true,
            "note",
            Some(Mode::ToolResult),
        ),
        (
            "no model named",
            vec![(MODEL, true)],
            None,
            vec!["turn_system_cleared", "tool_result"],
            true,
            "note",
            Some(Mode::ToolResult),
        ),
        (
            "plain prompt",
            vec![(MODEL, true)],
            Some(MODEL),
            vec!["turn_system_cleared", "tool_result"],
            false,
            "note",
            Some(Mode::ToolResult),
        ),
        (
            "at the size limit",
            vec![(MODEL, true)],
            Some(MODEL),
            vec!["turn_system_cleared", "tool_result"],
            true,
            &limit,
            Some(Mode::TurnSystemCleared),
        ),
        (
            "over the size limit",
            vec![(MODEL, true)],
            Some(MODEL),
            vec!["turn_system_cleared", "tool_result"],
            true,
            &over,
            Some(Mode::ToolResult),
        ),
        (
            "only turn_system_cleared, unknown model",
            vec![],
            Some(MODEL),
            vec!["turn_system_cleared"],
            true,
            "note",
            None,
        ),
        (
            "only turn_system_cleared, plain prompt",
            vec![(MODEL, true)],
            Some(MODEL),
            vec!["turn_system_cleared"],
            false,
            "note",
            None,
        ),
        (
            "then steer, unsupported",
            vec![(MODEL, false)],
            Some(MODEL),
            vec!["turn_system_cleared", "steer"],
            true,
            "note",
            None,
        ),
    ];
    for (case, reports, model, modes, template, text, expected) in cases {
        let rig = Rig::new().await;
        for (reported, supported) in reports {
            rig.supported(reported, supported).await;
        }
        rig.wait("reminder", &modes, template, text);
        rig.request(model).await;
        assert_eq!(rig.landed_as("reminder"), expected, "{case}");
        let send = rig.send("reminder");
        if expected.is_none() {
            // Still queued, durably, with its text, for a later boundary.
            assert_eq!(send.delivery, "", "{case}");
            assert_eq!(send.prompt.as_deref(), Some(text), "{case}");
            assert!(send.delivered.is_none(), "{case}");
        } else {
            assert_eq!(send.delivery, expected.unwrap().as_str(), "{case}");
        }
    }
}

/// The choice between requests (`delivery::choose`): a note is possible only with a tool
/// result due and a model that takes notes; otherwise the list's next mode wins. A note
/// goes out under the one name the runner declares: `turn_system` with
/// `TURN_SYSTEM_CLEARED` off, `turn_system_cleared` with it on; a list naming the other
/// falls through as on a model that takes no notes.
#[test]
fn the_boundary_choice_takes_turn_system_only_where_a_note_is_possible() {
    let ordered = |modes: Value| -> delivery::OrderedSend {
        serde_json::from_value(
            json!({"modes": modes, "sender": "notifier", "dedupe_key": null,
            "expires_at_ms": null, "landed_as": null, "template": "reminder"}),
        )
        .unwrap()
    };
    let off = &delivery_describe_for(crate::runner::host::OPENCODE2, false);
    let list = ordered(json!(["turn_system", "steer"]));
    assert_eq!(
        delivery::choose(&list, true, true, true, off),
        Some(Mode::TurnSystem)
    );
    assert_eq!(
        delivery::choose(&list, true, true, false, off),
        Some(Mode::Steer),
        "a model that takes no notes falls through"
    );
    assert_eq!(
        delivery::choose(&list, true, false, true, off),
        Some(Mode::Steer),
        "no tool result is due"
    );
    let only = ordered(json!(["turn_system"]));
    assert_eq!(delivery::choose(&only, false, false, true, off), None);
    assert_eq!(delivery::choose(&only, true, true, false, off), None);
    // A runner that doesn't declare `turn_system` (the OpenCode 1 runner) never chooses it.
    assert_eq!(
        delivery::choose(
            &list,
            true,
            true,
            true,
            &delivery_describe_for("opencode", false)
        ),
        Some(Mode::Steer)
    );
    // Off, the cleared name is never chosen, on any harness.
    let cleared = ordered(json!(["turn_system_cleared", "steer"]));
    assert_eq!(
        delivery::choose(&cleared, true, true, true, off),
        Some(Mode::Steer)
    );
    // On, a note goes out only under the cleared name, and the old name falls through.
    for harness in [crate::runner::host::OPENCODE2, crate::runner::host::PI] {
        let on = &delivery_describe_for(harness, true);
        assert_eq!(
            delivery::choose(&cleared, true, true, true, on),
            Some(Mode::TurnSystemCleared),
            "{harness}"
        );
        assert_eq!(
            delivery::choose(&cleared, true, true, false, on),
            Some(Mode::Steer),
            "{harness}: a model that takes no notes falls through"
        );
        assert_eq!(
            delivery::choose(&list, true, true, true, on),
            Some(Mode::Steer),
            "{harness}: turn_system is no longer taken"
        );
    }
}

/// A note lands once, at the request that first sends its call's result, and is kept as
/// a record of its own: no transcript entry, and never appended to the result. Every
/// later request lists every live note of the session, in landing order, with the same
/// anchor and bytes, while rides keep riding their results.
#[tokio::test]
async fn a_note_lands_once_and_every_later_request_lists_every_note_in_order() {
    let mut rig = Rig::new().await;
    rig.supported(MODEL, true).await;
    let head_before = rig.call("session.head", json!({})).await;
    rig.wait(
        "note-1",
        &["turn_system_cleared", "tool_result"],
        true,
        "First note.",
    );
    let first = rig.request(Some(MODEL)).await;
    let listed = json!([{"after_tool_use_id": "toolu_1", "text": "First note."}]);
    assert_eq!(first["turn_notes"], listed);
    assert!(
        rides(&first).is_empty(),
        "a note is never appended: {first}"
    );
    let landed = rig.send("note-1");
    assert_eq!(landed.delivery, "turn_system_cleared");
    let delivered = landed.delivered.clone().unwrap();
    assert_eq!(
        (
            delivered.r#as.as_str(),
            delivered.r#ref.as_deref(),
            delivered.call_key.as_deref()
        ),
        ("step", Some("toolu_1"), Some("s1/e1/toolu_1"))
    );
    assert!(
        landed.prompt.is_none(),
        "the text lives in the note's record alone"
    );
    let record = serde_json::to_string(&landed).unwrap();
    // The same request again (a retry) lands nothing new and lists the same note.
    assert_eq!(rig.request(Some(MODEL)).await["turn_notes"], listed);
    assert_eq!(serde_json::to_string(&rig.send("note-1")).unwrap(), record);
    // No transcript entry: the session holds only the host's rows.
    let page = rig
        .call("session.read", json!({"from_ordinal": 1, "limit": 50}))
        .await;
    let mids: Vec<&str> = page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["mid"].as_str().unwrap())
        .collect();
    assert_eq!(mids, ["e0", "e1", "e2"]);
    let head_after = rig.call("session.head", json!({})).await;
    assert_eq!(
        head_after["history_version"],
        head_before["history_version"]
    );

    // A later step carries a second note and a ride, landed together.
    rig.tool_step("e3", "toolu_2", "e4");
    rig.wait(
        "note-2",
        &["turn_system_cleared", "tool_result"],
        true,
        "Second note.",
    );
    rig.wait("ride-1", &["tool_result"], false, "A ride.");
    let second = rig.request(Some(MODEL)).await;
    assert_eq!(
        second["turn_notes"],
        json!([
            {"after_tool_use_id": "toolu_1", "text": "First note."},
            {"after_tool_use_id": "toolu_2", "text": "Second note."},
        ])
    );
    assert_eq!(rides(&second), ["ride-1"]);
    // A request on a model the auth plugin never reported to take notes still lists the
    // notes already placed: they are history the auth plugin renders, and one left out
    // would break its cache. (Only a model it reported to take none leaves a cleared note
    // out: `on_a_cleared_note_is_left_out_on_a_model_known_to_take_no_notes`.)
    rig.tool_step("e5", "toolu_3", "e6");
    let third = rig.request(Some("gpt-5")).await;
    assert_eq!(third["turn_notes"], second["turn_notes"]);
    assert_eq!(
        serde_json::to_string(&rig.send("note-1")).unwrap(),
        record,
        "a note's record never changes"
    );
}

/// The auth plugin's skip report ends the note placed after that call: it is recorded on
/// the send, as the plugin gave it, beside the note's record, which stays as it was, and
/// the note is no longer listed. A second report for the same call changes nothing, and a
/// report of a kind the runner doesn't know, or a malformed one, is ignored.
#[tokio::test]
async fn a_skip_report_ends_a_note_and_leaves_its_record_as_it_was() {
    let mut rig = Rig::new().await;
    rig.supported(MODEL, true).await;
    rig.wait(
        "note-1",
        &["turn_system_cleared", "tool_result"],
        true,
        "First note.",
    );
    rig.request(Some(MODEL)).await;
    rig.tool_step("e3", "toolu_2", "e4");
    rig.wait(
        "note-2",
        &["turn_system_cleared", "tool_result"],
        true,
        "Second note.",
    );
    rig.request(Some(MODEL)).await;
    let landing = |rig: &Rig, id: &str| {
        let ordered = rig.send(id).ordered.unwrap();
        serde_json::to_string(&(ordered.landed_as, ordered.tool_result)).unwrap()
    };
    let before = landing(&rig, "note-1");
    let writes = rig.runner.store.write_sites();
    for ignored in [
        json!({"kind": "something_new", "after_tool_use_id": "toolu_1"}),
        json!({"kind": "turn_note_skipped", "after_tool_use_id": "toolu_1"}),
        json!({"kind": "turn_note_skipped", "reason": "anchor_missing"}),
        json!({"kind": "turn_notes_supported", "model": MODEL}),
        json!({"kind": "turn_note_skipped", "after_tool_use_id": "toolu_9", "reason": "anchor_missing"}),
    ] {
        rig.report(ignored).await;
    }
    assert_eq!(
        rig.runner.store.write_sites(),
        writes,
        "an ignored report wrote"
    );
    rig.report(
        json!({"kind": "turn_note_skipped", "after_tool_use_id": "toolu_1",
        "reason": "a_reason_from_a_later_release"}),
    )
    .await;
    let skipped = rig
        .send("note-1")
        .ordered
        .unwrap()
        .turn_note_skipped
        .unwrap();
    assert_eq!(skipped.reason, "a_reason_from_a_later_release");
    assert_eq!(landing(&rig, "note-1"), before, "the note's record changed");
    assert_eq!(
        rig.request(Some(MODEL)).await["turn_notes"],
        json!([{"after_tool_use_id": "toolu_2", "text": "Second note."}])
    );
    rig.report(
        json!({"kind": "turn_note_skipped", "after_tool_use_id": "toolu_1",
        "reason": "before_user_message"}),
    )
    .await;
    assert_eq!(
        rig.send("note-1")
            .ordered
            .unwrap()
            .turn_note_skipped
            .unwrap()
            .reason,
        "a_reason_from_a_later_release",
        "the first skip stands"
    );
    // The send's receipt still names how and where it went out.
    let receipt = rig.send("note-1").delivered.unwrap();
    assert_eq!(receipt.call_key.as_deref(), Some("s1/e1/toolu_1"));
}

/// The auth plugin reports a model once, and again only when its answer changes, so the
/// answer is kept on the session record: a runner started over the same store knows it,
/// and the same answer again writes nothing.
#[tokio::test]
async fn a_models_answer_survives_a_restart_and_the_same_answer_writes_nothing() {
    let rig = Rig::new().await;
    rig.supported(MODEL, true).await;
    let writes = rig.runner.store.write_sites();
    rig.supported(MODEL, true).await;
    assert_eq!(
        rig.runner.store.write_sites(),
        writes,
        "the same answer was written again"
    );
    let restarted = Runner::with_hosts_and_clock(
        rig._f.store.clone(),
        crate::high_water::test_handle(&rig._f.store),
        rig._f.ledger.clone(),
        BTreeMap::new(),
        None,
        Arc::new(|| 2_000_000),
    )
    .unwrap();
    let session = restarted.session(&rig.reference).unwrap().unwrap();
    assert!(session.turn_notes.supports(Some(MODEL)));
    assert!(!session.turn_notes.supports(Some("claude-sonnet-5-5")));
}

/// A note shows where a ride shows: in its call's `delivered` list, which the request's
/// plan carries before the note leaves it, and as a notice fact on the call's result
/// entry, naming the call's key and that it went out as a turn note.
#[tokio::test]
async fn a_note_is_a_notice_on_the_result_entry_of_its_call() {
    let rig = Rig::new().await;
    rig.supported(MODEL, true).await;
    rig.wait(
        "note-1",
        &["turn_system_cleared", "tool_result"],
        true,
        "First note.",
    );
    rig.request(Some(MODEL)).await;
    let plan = rig
        .runner
        .request_ride_plan(&rig.reference)
        .unwrap()
        .unwrap();
    let delivered = serde_json::to_value(&plan).unwrap()["items"][0]["parts"][0]["rides"].clone();
    assert_eq!(delivered[0]["send_id"], "note-1");
    assert_eq!(
        delivered[0]["forms"],
        json!(["turn_system_cleared", "tool_result"])
    );
    let facts = rig
        .call(
            "session.read",
            json!({"from_ordinal": 1, "include_display_facts": true}),
        )
        .await;
    let entry = |mid: &str| {
        facts["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["mid"] == mid)
            .unwrap_or_else(|| panic!("no {mid}: {facts}"))
            .clone()
    };
    assert_eq!(
        entry("e2")["notices"],
        json!([{"part": 0, "call_key": "s1/e1/toolu_1", "send_id": "note-1", "sender": "notifier",
            "text": "First note.", "delivered_as": "turn_system_cleared"}])
    );
    assert!(entry("e1").get("notices").is_none());
}

/// A note's live `notice_delivered` event says how it went out as its read fact does
/// (`delivered_as: "turn_system_cleared"`), so a reader following the session can tell a
/// note, which clears after the next user message, from an ordinary notice without
/// waiting for a read. A ride landed by the same request is announced without the member,
/// which means `tool_result`, though its read fact spells that out.
#[tokio::test]
async fn a_notes_live_event_names_its_form_as_its_fact_does_and_a_rides_leaves_it_out() {
    let rig = Rig::new().await;
    rig.supported(MODEL, true).await;
    rig.wait(
        "note-1",
        &["turn_system_cleared", "tool_result"],
        true,
        "First note.",
    );
    rig.wait("ride-1", &["tool_result"], false, "A ride.");
    let answer = rig.request(Some(MODEL)).await;
    assert_eq!(rides(&answer), ["ride-1"], "{answer}");
    let facts = rig
        .call(
            "session.read",
            json!({"from_ordinal": 1, "include_display_facts": true}),
        )
        .await;
    let notices = facts["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["mid"] == "e2")
        .unwrap_or_else(|| panic!("no e2: {facts}"))["notices"]
        .clone();
    let fact = |send_id: &str| {
        notices
            .as_array()
            .unwrap_or_else(|| panic!("no notices on e2: {facts}"))
            .iter()
            .find(|fact| fact["send_id"] == send_id)
            .unwrap_or_else(|| panic!("no fact for {send_id}: {notices}"))
            .clone()
    };
    let mut live = rig
        .runner
        .subscribe(&rig.binding, &json!({"from": "start"}))
        .await
        .unwrap_or_else(|refusal| panic!("session.subscribe refused: {refusal:?}"));
    let events: Vec<Value> = rig
        .runner
        .poll(&mut live)
        .unwrap()
        .into_iter()
        .map(|frame| frame["event"].clone())
        .filter(|event| event["type"] == "notice_delivered")
        .collect();
    let event = |send_id: &str| {
        events
            .iter()
            .find(|event| event["send_id"] == send_id)
            .unwrap_or_else(|| panic!("no live event for {send_id}: {events:?}"))
            .clone()
    };
    let note = event("note-1");
    assert_eq!(fact("note-1")["delivered_as"], "turn_system_cleared");
    assert_eq!(
        note["delivered_as"],
        fact("note-1")["delivered_as"],
        "{note}"
    );
    let decoded = cortexkit_role_llm_runner::live::LiveEvent::decode_strict(&note).unwrap();
    let cortexkit_role_llm_runner::live::LiveEvent::NoticeDelivered(decoded) = decoded else {
        panic!("not a notice event: {note}");
    };
    assert_eq!(decoded.delivered_as.as_deref(), Some("turn_system_cleared"));
    let ride = event("ride-1");
    assert_eq!(fact("ride-1")["delivered_as"], "tool_result");
    assert!(ride.get("delivered_as").is_none(), "{ride}");
    // Everything else the two say about each send agrees too.
    for (send_id, live) in [("note-1", note), ("ride-1", ride)] {
        let fact = fact(send_id);
        for member in ["part", "call_key", "sender", "text"] {
            assert_eq!(live[member], fact[member], "{send_id} {member}");
        }
    }
}

/// The notices the session's read serves on `mid`, with display facts.
async fn notices_on(rig: &Rig, mid: &str) -> Value {
    let facts = rig
        .call(
            "session.read",
            json!({"from_ordinal": 1, "include_display_facts": true}),
        )
        .await;
    facts["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["mid"] == mid)
        .unwrap_or_else(|| panic!("no {mid}: {facts}"))["notices"]
        .clone()
}

/// The ride the rides-only plan lists for `send_id`.
fn planned_ride(rig: &Rig, send_id: &str) -> Value {
    let plan = rig
        .runner
        .request_ride_plan(&rig.reference)
        .unwrap()
        .expect("sends landed");
    serde_json::to_value(&plan).unwrap()["items"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|item| item["parts"].as_array().cloned().unwrap_or_default())
        .flat_map(|part| part["rides"].as_array().cloned().unwrap_or_default())
        .find(|ride| ride["send_id"] == send_id)
        .unwrap_or_else(|| panic!("no ride for {send_id}"))
}

/// The live `notice_delivered` events the session has published, from its start.
async fn notice_events(rig: &Rig) -> Vec<Value> {
    let mut live = rig
        .runner
        .subscribe(&rig.binding, &json!({"from": "start"}))
        .await
        .unwrap_or_else(|refusal| panic!("session.subscribe refused: {refusal:?}"));
    rig.runner
        .poll(&mut live)
        .unwrap()
        .into_iter()
        .map(|frame| frame["event"].clone())
        .filter(|event| event["type"] == "notice_delivered")
        .collect()
}

/// Each switch setting lists exactly its note mode, in both hosts' `delivery_order_modes`
/// and in the owner's head grant (`session.head`'s `sender.modes`, which grants exactly
/// the modes the runner declares): `turn_system_cleared` on, as the switch ships, and
/// `turn_system` in its place off. The shipped describe answers and a runner started
/// without a test override list the on setting; a runner switched off answers
/// `role.describe` and `session.head` with the other.
#[tokio::test]
async fn each_switch_setting_lists_exactly_its_note_mode() {
    let off = json!(["tool_result", "turn_system", "steer", "idle_start"]);
    let on = json!(["tool_result", "turn_system_cleared", "steer", "idle_start"]);
    for (cleared, expected) in [(false, &off), (true, &on)] {
        for describe in [describe_opencode2_with(cleared), describe_pi_with(cleared)] {
            cortexkit_role_llm_runner::describe::check_describe(&describe)
                .expect("describe fails the consumer check");
            assert_eq!(&describe["delivery_order_modes"], expected, "{cleared}");
        }
    }
    assert_eq!(describe_opencode2()["delivery_order_modes"], on);
    assert_eq!(describe_pi()["delivery_order_modes"], on);
    let rig = Rig::new().await;
    assert_eq!(
        rig.call("role.describe", json!({})).await["delivery_order_modes"],
        on
    );
    assert_eq!(
        rig.call("session.head", json!({})).await["sender"]["modes"],
        on
    );
    rig.runner.set_turn_system_cleared(false);
    assert_eq!(
        rig.call("role.describe", json!({})).await["delivery_order_modes"],
        off
    );
    assert_eq!(
        rig.call("session.head", json!({})).await["sender"]["modes"],
        off
    );
}

/// With the switch off, a send listing `turn_system_cleared` before a mode the runner
/// takes is admitted and rides as `tool_result`, and neither its stored list nor the ride
/// forms served for it name `turn_system_cleared`: a build before llm-runner 0.8.29 can't
/// decode that name, and a build with the switch off may still roll back to one.
#[tokio::test]
async fn off_a_send_naming_turn_system_cleared_rides_and_stores_no_such_name() {
    let rig = Rig::new().await;
    rig.runner.set_turn_system_cleared(false);
    rig.supported(MODEL, true).await;
    rig.call(
        "session.send",
        json!({"prompt": "A reminder.", "send_id": "cleared-first",
            "delivery": ["turn_system_cleared", "tool_result"]}),
    )
    .await;
    let key = rig.stored_key("cleared-first");
    assert_eq!(rig.send(&key).ordered.unwrap().modes, [Mode::ToolResult]);
    let answer = rig.request(Some(MODEL)).await;
    assert_eq!(rig.landed_as(&key), Some(Mode::ToolResult));
    assert_eq!(rides(&answer), std::slice::from_ref(&key));
    assert_eq!(answer["turn_notes"], json!([]));
    assert_eq!(planned_ride(&rig, &key)["forms"], json!(["tool_result"]));
    let stored: Value = rig
        .runner
        .store
        .read(&rig.reference, |tx| tx.send::<Value>(&key))
        .unwrap()
        .unwrap();
    assert!(
        !stored.to_string().contains("turn_system_cleared"),
        "{stored}"
    );
}

/// With the switch on, a template reminder listing `turn_system_cleared` first lands as a
/// note under that name, and every read serves it so: the carrying tool part's ride
/// (its `delivered` item with the send's forms), the notice fact on the call's result
/// entry and on its display row, and the live `notice_delivered` event, never a transcript
/// entry. Free text listing it rides its tool result; a list naming `turn_system` falls
/// through to its next mode, and one naming only `turn_system` is refused as undeclared.
#[tokio::test]
async fn on_a_note_lands_and_reads_as_turn_system_cleared() {
    let rig = Rig::new().await;
    rig.runner.set_turn_system_cleared(true);
    rig.supported(MODEL, true).await;
    let refused = rig
        .runner
        .dispatch(
            &rig.binding,
            json!({"method": "session.send", "params": {"prompt": "Old.", "send_id": "old-only",
                "delivery": ["turn_system"]}})
            .to_string()
            .as_bytes(),
        )
        .await
        .unwrap_err();
    assert_eq!(refused.code, errors::DELIVERY_UNSUPPORTED, "{refused:?}");
    rig.call(
        "session.send",
        json!({"prompt": "Free text.", "send_id": "free",
            "delivery": ["turn_system_cleared", "tool_result"]}),
    )
    .await;
    let free = rig.stored_key("free");
    assert_eq!(
        rig.send(&free).ordered.unwrap().modes,
        [Mode::TurnSystemCleared, Mode::ToolResult],
        "a declared mode is kept"
    );
    rig.wait(
        "note-1",
        &["turn_system_cleared", "tool_result"],
        true,
        "First note.",
    );
    rig.wait(
        "old-name",
        &["turn_system", "tool_result"],
        true,
        "Old name.",
    );
    let head_before = rig.call("session.head", json!({})).await;
    let answer = rig.request(Some(MODEL)).await;
    let listed = json!([{"after_tool_use_id": "toolu_1", "text": "First note."}]);
    assert_eq!(answer["turn_notes"], listed);
    assert_eq!(rig.landed_as("note-1"), Some(Mode::TurnSystemCleared));
    assert_eq!(rig.send("note-1").delivery, "turn_system_cleared");
    assert_eq!(rig.landed_as(&free), Some(Mode::ToolResult));
    assert_eq!(rig.landed_as("old-name"), Some(Mode::ToolResult));
    assert_eq!(rides(&answer), [free.as_str(), "old-name"], "{answer}");

    // The ride record on the carrying tool part.
    let ride = planned_ride(&rig, "note-1");
    assert_eq!(ride["forms"], json!(["turn_system_cleared", "tool_result"]));
    assert_eq!(ride["text"], "First note.");
    // The notice fact on the call's result entry, and on its display row.
    let fact = json!({"part": 0, "call_key": "s1/e1/toolu_1", "send_id": "note-1",
        "sender": "notifier", "text": "First note.", "delivered_as": "turn_system_cleared"});
    let notices = notices_on(&rig, "e2").await;
    let note_fact = notices
        .as_array()
        .unwrap()
        .iter()
        .find(|fact| fact["send_id"] == "note-1")
        .unwrap_or_else(|| panic!("no fact for note-1: {notices}"))
        .clone();
    assert_eq!(note_fact, fact);
    let display = rig
        .call(
            "session.history",
            json!({"from_ordinal": 1, "limit": 100, "form": "display"}),
        )
        .await;
    let row = display["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["mid"] == "e2")
        .unwrap_or_else(|| panic!("no display row e2: {display}"))
        .clone();
    assert!(
        row["row"]["notices"]
            .as_array()
            .is_some_and(|facts| facts.contains(&fact)),
        "{row}"
    );
    // The live event names the same form.
    let events = notice_events(&rig).await;
    let event = events
        .iter()
        .find(|event| event["send_id"] == "note-1")
        .unwrap_or_else(|| panic!("no live event for note-1: {events:?}"));
    assert_eq!(event["delivered_as"], "turn_system_cleared", "{event}");
    for member in ["part", "call_key", "sender", "text"] {
        assert_eq!(event[member], fact[member], "{member}");
    }
    // No transcript entry, and history doesn't move.
    let page = rig
        .call("session.read", json!({"from_ordinal": 1, "limit": 50}))
        .await;
    let mids: Vec<&str> = page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["mid"].as_str().unwrap())
        .collect();
    assert_eq!(mids, ["e0", "e1", "e2"]);
    assert!(!page
        .to_string()
        .contains("\"mode\":\"turn_system_cleared\""));
    let head_after = rig.call("session.head", json!({})).await;
    assert_eq!(
        head_after["history_version"],
        head_before["history_version"]
    );
}

/// A note landed as `turn_system_cleared` follows the view library's rule for that form
/// (`render::cleared_ride`): a request to a model the auth plugin reported takes no notes
/// leaves it out, never appending it to its result; a request to a model it never
/// reported lists it, for the auth plugin to place only where it confirms clearing; and a
/// request back on the note's model lists exactly what it listed before. Its record never
/// changes.
#[tokio::test]
async fn on_a_cleared_note_is_left_out_on_a_model_known_to_take_no_notes() {
    let mut rig = Rig::new().await;
    rig.runner.set_turn_system_cleared(true);
    rig.supported(MODEL, true).await;
    rig.supported("claude-haiku-4", false).await;
    rig.wait(
        "note-1",
        &["turn_system_cleared", "tool_result"],
        true,
        "First note.",
    );
    let first = rig.request(Some(MODEL)).await;
    let listed = json!([{"after_tool_use_id": "toolu_1", "text": "First note."}]);
    assert_eq!(first["turn_notes"], listed);
    let record = serde_json::to_string(&rig.send("note-1")).unwrap();
    rig.tool_step("e3", "toolu_2", "e4");
    let no_notes = rig.request(Some("claude-haiku-4")).await;
    assert_eq!(no_notes["turn_notes"], json!([]), "{no_notes}");
    assert!(rides(&no_notes).is_empty(), "{no_notes}");
    assert_eq!(rig.request(Some("gpt-5")).await["turn_notes"], listed);
    assert_eq!(rig.request(None).await["turn_notes"], listed);
    assert_eq!(rig.request(Some(MODEL)).await["turn_notes"], listed);
    assert_eq!(serde_json::to_string(&rig.send("note-1")).unwrap(), record);
}

/// A note that landed as `turn_system` while the switch was off keeps the name it landed
/// under and its listing once the switch is on: every later request carries it exactly as
/// before, on any model, so no request a model was already sent changes.
#[tokio::test]
async fn a_note_landed_before_the_switch_keeps_its_name_and_listing() {
    let mut rig = Rig::new().await;
    rig.runner.set_turn_system_cleared(false);
    rig.supported(MODEL, true).await;
    rig.wait(
        "note-1",
        &["turn_system", "tool_result"],
        true,
        "First note.",
    );
    let before = rig.request(Some(MODEL)).await;
    assert_eq!(rig.landed_as("note-1"), Some(Mode::TurnSystem));
    rig.runner.set_turn_system_cleared(true);
    rig.supported("claude-haiku-4", false).await;
    rig.tool_step("e3", "toolu_2", "e4");
    for model in [Some(MODEL), Some("claude-haiku-4"), Some("gpt-5")] {
        assert_eq!(
            rig.request(model).await["turn_notes"],
            before["turn_notes"],
            "{model:?}"
        );
    }
    assert_eq!(
        notices_on(&rig, "e2").await[0]["delivered_as"],
        "turn_system"
    );
}

/// A request its plugin joins to what it holds is answered only the plan items of the
/// messages it appends, yet lists every note the whole plan renders: a note whose ride is
/// on an earlier message is listed as in an answer in full, and the appended items lose
/// only notes' rides.
#[tokio::test]
async fn a_short_answer_lists_the_notes_of_the_whole_plan() {
    let mut rig = Rig::new().await;
    rig.supported(MODEL, true).await;
    rig.wait(
        "note-1",
        &["turn_system_cleared", "tool_result"],
        true,
        "First note.",
    );
    rig.request(Some(MODEL)).await;
    rig.tool_step("e3", "toolu_2", "e4");
    rig.wait("ride-1", &["tool_result"], false, "A ride.");
    let whole = rig.request(Some(MODEL)).await;
    let plan = rig
        .runner
        .request_ride_plan(&rig.reference)
        .unwrap()
        .unwrap();
    let last = plan.items.len() - 1;
    let mut sent = serde_json::to_value(&plan.items[last..]).unwrap();
    let mut short = json!({});
    rig.runner
        .answer_planned_turn_notes(
            &rig.reference,
            &mut short,
            &plan.items,
            &mut sent,
            Some(MODEL),
        )
        .unwrap();
    assert_eq!(
        short["turn_notes"],
        json!([{"after_tool_use_id": "toolu_1", "text": "First note."}])
    );
    assert_eq!(short["turn_notes"], whole["turn_notes"]);
    assert_eq!(rides(&json!({"ride_plan": {"items": sent}})), ["ride-1"]);
}

/// The auth plugin's plan-note reports (Pi): `plan_notes_supported` sets the note form for
/// that model, an unchanged answer writes nothing, `supported: false` ends the notes listed
/// for requests to that model, and `plan_note_unanchored` ends the note after the entry it
/// names.
#[tokio::test]
async fn the_plugins_plan_note_reports_set_the_form_and_end_notes_it_cannot_place() {
    let rig = Rig::new().await;
    let form = || {
        rig.runner
            .reported_plan_note_form(&rig.reference, Some(MODEL))
    };
    assert_eq!(
        form(),
        None,
        "a model the plugin never reported takes no note"
    );
    let report = |supported: bool| json!({"kind": "plan_notes_supported", "model": MODEL, "supported": supported});
    rig.report(report(true)).await;
    assert_eq!(form(), Some(crate::runner::plan_notes::forms::SYSTEM));
    let writes = rig.runner.store.write_sites();
    rig.report(report(true)).await;
    assert_eq!(
        rig.runner.store.write_sites(),
        writes,
        "an unchanged answer wrote"
    );

    let note = |after: &str, route: &str| crate::runner::plan_notes::PlanNote {
        generation: 1,
        run_id: "run".into(),
        after: after.into(),
        texts: vec!["Note.".into()],
        form: "system".into(),
        route: route.into(),
        at_ms: 1,
        lost_at_ms: None,
    };
    let mut session = rig.runner.session(&rig.reference).unwrap().unwrap();
    session
        .change
        .notes
        .push(note("m1", &format!("anthropic/{MODEL}")));
    session
        .change
        .notes
        .push(note("m2", "anthropic/claude-sonnet-5-5"));
    session
        .change
        .notes
        .push(note("m3", "anthropic/claude-sonnet-5-5"));
    rig.runner
        .store
        .write(&rig.reference, |tx| tx.put_session(&session, 1_000_000))
        .unwrap();
    let listed = || -> Vec<String> {
        rig.runner
            .listed_plan_notes(&rig.reference)
            .unwrap()
            .into_iter()
            .map(|note| note.after)
            .collect()
    };
    rig.report(report(false)).await;
    assert_eq!(form(), None);
    assert_eq!(listed(), ["m2", "m3"], "only the note to that model ended");
    rig.report(json!({"kind": "plan_note_unanchored", "after": "m3"}))
        .await;
    assert_eq!(listed(), ["m2"]);
    rig.report(json!({"kind": "plan_note_unanchored"})).await;
    assert_eq!(listed(), ["m2"], "a report naming no anchor ends nothing");
}
