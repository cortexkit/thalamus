//! `session.history` on a Pi session: the runner's index of Pi's active path, numbered
//! from 1, with bodies read from Pi's journal and display rows from the Pi projection.
use super::*;
use crate::RunnerAssembly;
use serde_json::json;
use std::io::Write;

pub(super) struct Rig {
    _dir: tempfile::TempDir,
    _f: stand_in::Fixture,
    runner: Arc<Runner>,
    binding: Binding,
}

fn entry(id: &str, parent: Option<&str>, role: &str, text: &str, at: u32) -> Value {
    let mut message = json!({"role": role, "content": [{"type": "text", "text": text}]});
    if role == "assistant" {
        message["stopReason"] = json!("stop");
    }
    json!({"type": "message", "id": id, "parentId": parent,
        "timestamp": format!("2026-10-31T10:00:{at:02}.000Z"), "message": message})
}

impl Rig {
    /// A Pi head whose journal holds e0..e9 on its active path plus one abandoned
    /// branch; the runner has indexed the active path, e0..e9, as ordinals 1..10.
    async fn new() -> Self {
        let mut rows = Vec::new();
        for index in 0..10u32 {
            let parent = (index > 0).then(|| format!("e{}", index - 1));
            let role = if index % 2 == 0 { "user" } else { "assistant" };
            rows.push(entry(
                &format!("e{index}"),
                parent.as_deref(),
                role,
                &format!("text {index}"),
                index,
            ));
        }
        let abandoned = entry("abandoned", Some("e2"), "user", "old branch", 30);
        Self::journal(rows, Some((4, abandoned))).await
    }

    /// A Pi head whose journal holds `rows` in order, with `abandoned` written before the
    /// row at its index; the runner has indexed `rows`, numbered from 1.
    pub(super) async fn journal(rows: Vec<Value>, abandoned: Option<(usize, Value)>) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("session.jsonl");
        let mut out = std::fs::File::create(&file).unwrap();
        writeln!(
            out,
            "{}",
            json!({"type":"session","version":3,"id":"pi-history","cwd":"/p"})
        )
        .unwrap();
        for (index, row) in rows.iter().enumerate() {
            if let Some((_, abandoned)) = abandoned.as_ref().filter(|(at, _)| *at == index) {
                writeln!(out, "{abandoned}").unwrap();
            }
            writeln!(out, "{row}").unwrap();
        }
        drop(out);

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
        session.key = "pi-history-host".into();
        session.lineage_generation = 1;
        session.lineage = crate::runner::lineage::lineage_id(&reference, 1);
        session.launch.session_ref = reference.clone();
        let locator = store::harness_content::ContentLocator::Pi {
            file: file.clone(),
            session: "pi-history".into(),
        };
        f.runner
            .store
            .write(&reference, |tx| {
                tx.put_session(&session, 1_000_000)?;
                tx.put_content_locator(&locator)?;
                for (at, row) in rows.iter().enumerate() {
                    tx.append_transcript(
                        &session,
                        &[store::transcript::NewEntry {
                            raw: &row.to_string(),
                            written_at: 1_793_440_800_000 + at as u64 * 1000,
                            run_id: None,
                            delivered_as: None,
                            tag_rendered: false,
                        }],
                    )?;
                }
                Ok(())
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
        let session = runner.session(&reference).unwrap().unwrap();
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
        Self {
            _dir: dir,
            _f: f,
            runner,
            binding,
        }
    }

    pub(super) fn reader(&self) -> (&Runner, &Binding) {
        (&self.runner, &self.binding)
    }

    async fn history(&self, params: Value) -> Result<Value, Refusal> {
        self.call("session.history", params).await
    }

    async fn call(&self, method: &str, params: Value) -> Result<Value, Refusal> {
        let body = serde_json::to_vec(&json!({"method": method, "params": params})).unwrap();
        let reply = self.runner.dispatch(&self.binding, &body).await?;
        Ok(serde_json::from_str(&reply).unwrap())
    }
}

fn ids(page: &Value) -> Vec<String> {
    page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["mid"].as_str().unwrap().to_owned())
        .collect()
}

fn ordinals(page: &Value) -> Vec<Option<u64>> {
    page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["ordinal"].as_u64())
        .collect()
}

/// Paging back from the newest page reaches the session's first entry, and paging
/// forward again comes back the same way, never through the abandoned branch.
#[tokio::test]
async fn history_pages_back_over_the_whole_path_and_forward_again() {
    let rig = Rig::new().await;
    let newest = rig.history(json!({"limit": 3})).await.unwrap();
    assert_eq!(ids(&newest), ["e7", "e8", "e9"]);
    assert_eq!(ordinals(&newest), [Some(8), Some(9), Some(10)]);
    assert!(newest["newer"].is_null());
    let middle = rig
        .history(json!({"cursor": newest["older"], "limit": 3}))
        .await
        .unwrap();
    assert_eq!(ids(&middle), ["e4", "e5", "e6"]);
    let early = rig
        .history(json!({"cursor": middle["older"], "limit": 3}))
        .await
        .unwrap();
    assert_eq!(
        ids(&early),
        ["e1", "e2", "e3"],
        "the abandoned branch is not on the path"
    );
    let oldest = rig
        .history(json!({"cursor": early["older"], "limit": 3}))
        .await
        .unwrap();
    assert_eq!(ids(&oldest), ["e0"]);
    assert_eq!(ordinals(&oldest), [Some(1)]);
    assert!(oldest["older"].is_null());
    let forward = rig
        .history(json!({"cursor": oldest["newer"], "limit": 3}))
        .await
        .unwrap();
    assert_eq!(ids(&forward), ["e1", "e2", "e3"]);
    let onward = rig
        .history(json!({"cursor": forward["newer"], "limit": 3}))
        .await
        .unwrap();
    assert_eq!(ids(&onward), ["e4", "e5", "e6"]);
    assert_eq!(ordinals(&onward), [Some(5), Some(6), Some(7)]);
}

/// Anchors by message id and by ordinal resolve on the path; an entry off the active
/// path is unknown.
#[tokio::test]
async fn history_anchors_resolve_on_the_active_path() {
    let rig = Rig::new().await;
    let from = rig
        .history(json!({"from_mid": "e1", "limit": 3}))
        .await
        .unwrap();
    assert_eq!(ids(&from), ["e1", "e2", "e3"]);
    let before = rig
        .history(json!({"before_mid": "e6", "limit": 3}))
        .await
        .unwrap();
    assert_eq!(ids(&before), ["e3", "e4", "e5"]);
    let first = rig
        .history(json!({"before_mid": "e3", "limit": 3}))
        .await
        .unwrap();
    assert_eq!(ids(&first), ["e0", "e1", "e2"]);
    let from_ordinal = rig
        .history(json!({"from_ordinal": 9, "limit": 3}))
        .await
        .unwrap();
    assert_eq!(ids(&from_ordinal), ["e8", "e9"]);
    let refused = rig
        .history(json!({"from_mid": "abandoned"}))
        .await
        .unwrap_err();
    assert_eq!(refused.code, errors::UNKNOWN_MID);
}

/// The display form maps Pi's entries with the contract's Pi projection.
#[tokio::test]
async fn history_display_rows_use_the_pi_projection() {
    let rig = Rig::new().await;
    let page = rig
        .history(json!({"before_mid": "e3", "limit": 3, "form": "display"}))
        .await
        .unwrap();
    let rows = page["messages"].as_array().unwrap();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0]["row"]["role"], "user");
    assert_eq!(rows[1]["row"]["role"], "assistant");
    assert_eq!(rows[1]["row"]["text"], "text 1");
}

#[tokio::test]
async fn adopted_replies_show_only_the_model_recorded_by_pi() {
    let mut known = entry("e1", Some("e0"), "assistant", "first reply", 1);
    known["message"]["provider"] = json!("probe");
    known["message"]["model"] = json!("earlier-model");
    let rig = Rig::journal(
        vec![
            entry("e0", None, "user", "first", 0),
            known,
            entry("e2", Some("e1"), "user", "second", 2),
            entry("e3", Some("e2"), "assistant", "second reply", 3),
        ],
        None,
    )
    .await;
    let page = rig.history(json!({"form":"display"})).await.unwrap();
    let facts = rig
        .call(
            "session.read",
            json!({"from_ordinal":1, "include_display_facts":true}),
        )
        .await
        .unwrap();
    assert_eq!(by_mid(&page, "e1")["row"]["model"], "earlier-model");
    assert_eq!(
        by_mid(&facts, "e1")["reply_model"]["model"],
        "earlier-model"
    );
    assert!(by_mid(&page, "e3")["row"].get("model").is_none());
    assert!(by_mid(&facts, "e3").get("reply_model").is_none());
}

#[tokio::test]
async fn history_display_preserves_the_inline_pi_image_row() {
    use cortexkit_role_llm_runner::display::{self, DisplayPage};

    let mut message = entry("photo", None, "user", "A photo", 0);
    message["message"]["content"].as_array_mut().unwrap().push(json!({
        "type": "image", "mimeType": "image/png",
        "data": "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+a8ioAAAAASUVORK5CYII="
    }));
    let expected = display::pi(&message, None).unwrap();
    let rig = Rig::journal(vec![message], None).await;
    let page: DisplayPage = serde_json::from_value(
        rig.history(json!({"form": "display", "from_ordinal": 1, "limit": 1}))
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(page.messages[0].mid, "photo");
    assert_eq!(
        serde_json::to_vec(&page.messages[0].row).unwrap(),
        serde_json::to_vec(&expected).unwrap(),
        "display must keep the original Pi image's part key and reference fields"
    );
}

/// A Pi head whose journal holds one step that used tools: a prompt (e0), a reply
/// calling `call_0` and `call_1` (e1), each call's result (e2, e3) and the final reply
/// (e4). One send rode `call_1`'s result, as a notice speaking for an agent.
async fn tool_step() -> Rig {
    let call = |id: &str| json!({"type": "toolCall", "id": id, "name": "read", "arguments": {}});
    let answer = |id: &str, parent: &str, call: &str, at: &str| {
        json!({"type": "message", "id": id, "parentId": parent, "timestamp": at,
            "message": {"role": "toolResult", "toolCallId": call, "toolName": "read",
                "content": [{"type": "text", "text": format!("{call} output")}], "isError": false}})
    };
    let rows = vec![
        entry("e0", None, "user", "read both", 0),
        json!({"type": "message", "id": "e1", "parentId": "e0",
            "timestamp": "2026-10-31T10:00:01.250Z",
            "message": {"role": "assistant", "stopReason": "toolUse",
                "content": [{"type": "text", "text": "reading"}, call("call_0"), call("call_1")]}}),
        answer("e2", "e1", "call_0", "2026-10-31T10:00:03.500Z"),
        answer("e3", "e2", "call_1", "2026-10-31T10:00:07.000Z"),
        entry("e4", Some("e3"), "assistant", "done", 9),
    ];
    let rig = Rig::journal(rows, None).await;
    let reference = rig.binding.session_ref().unwrap();
    let lineage = rig.runner.session(&reference).unwrap().unwrap().lineage;
    // The ride record a landing keeps on Pi: the assistant entry and the call's own id.
    let mut send: SendRecord = serde_json::from_value(json!({
        "send_id": json!(["notifier", "ride-1"]).to_string(),
        "sender": "notifier", "lineage": lineage, "fields": {}, "delivery": "tool_result",
        "ordered": {"modes": ["tool_result"], "sender": "notifier", "dedupe_key": null,
            "expires_at_ms": null, "landed_as": "tool_result",
            "tool_result": {"mid": "e1", "part": 2, "call_key": "call_1",
                "rendered": "\n\nreminder", "entry_mid": "", "entry": "", "at": 5}},
        "run_id": "r", "delivery_id": "ride-1", "state": "accepted", "first": false,
        "accepted_at": 1,
    }))
    .unwrap();
    send.marks.speaks_for = Some(cortexkit_role_llm_runner::message_marks::SpeaksFor::new(
        "agent-a",
    ));
    rig.runner
        .store
        .write(&reference, |tx| tx.put_send(&send.send_id, &send))
        .unwrap();
    rig
}

/// A model step that no `tool_result` send waits for writes nothing, even when the reply
/// whose results it carries asked for tools: only a step that lands a send records that
/// it carried those results. Nearly every step is such a step.
#[tokio::test]
async fn a_model_step_no_send_waits_for_writes_nothing() {
    let call = |id: &str| json!({"type": "toolCall", "id": id, "name": "read", "arguments": {}});
    let answer = |id: &str, parent: &str, call: &str, at: &str| {
        json!({"type": "message", "id": id, "parentId": parent, "timestamp": at,
            "message": {"role": "toolResult", "toolCallId": call, "toolName": "read",
                "content": [{"type": "text", "text": format!("{call} output")}], "isError": false}})
    };
    // The step about to go out carries the results of e1's two calls.
    let rows = vec![
        entry("e0", None, "user", "read both", 0),
        json!({"type": "message", "id": "e1", "parentId": "e0",
            "timestamp": "2026-10-31T10:00:01.250Z",
            "message": {"role": "assistant", "stopReason": "toolUse",
                "content": [{"type": "text", "text": "reading"}, call("call_0"), call("call_1")]}}),
        answer("e2", "e1", "call_0", "2026-10-31T10:00:03.500Z"),
        answer("e3", "e2", "call_1", "2026-10-31T10:00:07.000Z"),
    ];
    let rig = Rig::journal(rows, None).await;
    let reference = rig.binding.session_ref().unwrap();
    let writes = rig.runner.store.write_sites();
    rig.runner
        .land_request_rides(&reference, None)
        .await
        .unwrap();
    assert_eq!(
        rig.runner.store.write_sites(),
        writes,
        "a step no send waited for wrote"
    );
    let session = rig.runner.session(&reference).unwrap().unwrap();
    assert_eq!(session.tool_result_step, None);
}

fn by_mid<'a>(page: &'a Value, mid: &str) -> &'a Value {
    page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["mid"] == mid)
        .unwrap_or_else(|| panic!("no {mid}: {page}"))
}

/// Pi's journal rows are written after the tool lane ran. Read and history display the
/// lane times when present, and omit them for a call known only from the journal.
#[tokio::test]
async fn pi_call_times_come_from_the_lane_even_when_journal_rows_are_late() {
    let rig = tool_step().await;
    let before = rig.call("session.head", json!({})).await.unwrap();
    let key = "s1/e1/call_0";
    rig.runner
        .store
        .write(&rig.binding.session_ref().unwrap(), |tx| {
            tx.record_call_dispatched_at(key, 1_793_440_700_000)?;
            tx.record_call_answered_at(key, 1_793_440_701_000)
        })
        .unwrap();
    let facts = rig
        .call(
            "session.read",
            json!({"from_ordinal": 1, "include_display_facts": true}),
        )
        .await
        .unwrap();
    let reply = by_mid(&facts, "e1");
    assert_eq!(
        reply["tool_times"],
        json!([
            {"tool_call_id": "call_0", "started_at": 1_793_440_700_000_u64,
                "finished_at": 1_793_440_701_000_u64, "call_key": "s1/e1/call_0"},
            {"tool_call_id": "call_1", "call_key": "s1/e1/call_1"},
        ])
    );
    let keys: Vec<&Value> = reply["tool_calls"]
        .as_array()
        .unwrap()
        .iter()
        .map(|call| &call["call_key"])
        .collect();
    assert_eq!(keys, [&json!("s1/e1/call_0"), &json!("s1/e1/call_1")]);
    let display = rig
        .history(json!({"from_ordinal": 1, "limit": 10, "form": "display"}))
        .await
        .unwrap();
    let calls: Vec<Value> = by_mid(&display, "e1")["row"]["parts"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|part| part["type"] == "tool_call")
        .map(|part| json!([part["call_key"], part["started_at"], part["finished_at"]]))
        .collect();
    assert_eq!(
        calls,
        [
            json!(["s1/e1/call_0", 1_793_440_700_000_u64, 1_793_440_701_000_u64]),
            json!(["s1/e1/call_1", null, null]),
        ]
    );
    let after = rig.call("session.head", json!({})).await.unwrap();
    assert_eq!(after["history_version"], before["history_version"]);
}

/// A send that rode a Pi tool result is a notice on the `toolResult` entry that carried
/// it, at its first part, under the carrying call's key, and nowhere else. A default read
/// carries no notice.
#[tokio::test]
async fn a_pi_ride_is_a_notice_on_the_result_entry_that_carried_it() {
    let rig = tool_step().await;
    let fact = json!([{"part": 0, "call_key": "s1/e1/call_1", "send_id": "ride-1",
        "sender": "notifier", "text": "reminder", "delivered_as": "tool_result",
        "speaks_for": {"agent_id": "agent-a"}}]);
    let facts = rig
        .call(
            "session.read",
            json!({"from_ordinal": 1, "include_display_facts": true}),
        )
        .await
        .unwrap();
    for mid in ["e0", "e1", "e2", "e4"] {
        assert!(by_mid(&facts, mid).get("notices").is_none(), "{mid}");
    }
    assert_eq!(by_mid(&facts, "e3")["notices"], fact);
    let display = rig
        .history(json!({"from_ordinal": 1, "limit": 10, "form": "display"}))
        .await
        .unwrap();
    assert_eq!(by_mid(&display, "e3")["row"]["notices"], fact);
    assert!(by_mid(&display, "e2")["row"].get("notices").is_none());
    let plain = rig
        .call("session.read", json!({"from_ordinal": 1}))
        .await
        .unwrap();
    assert!(plain["messages"]
        .as_array()
        .unwrap()
        .iter()
        .all(|entry| entry.get("notices").is_none()));
}

/// Records on the session that the runner it moved from held its entries up to `through`
/// (what `move-sessions` records), as `thalamus-pi`.
fn imported_through(rig: &Rig, through: &str) {
    let reference = rig.binding.session_ref().unwrap();
    rig.runner
        .store
        .write(&reference, |tx| {
            let (ordinal, written_at) =
                super::call_identity::index_of(tx)(through)?.expect("the entry is indexed");
            let mut session = tx
                .session::<SessionRecord>()?
                .expect("the session is recorded");
            session.imported_calls = vec![super::call_identity::ImportedCalls {
                carrier: "thalamus-pi".into(),
                through: Some(super::call_identity::Through {
                    mid: through.into(),
                    ordinal,
                    written_at,
                }),
                keys: Default::default(),
            }];
            tx.put_session(&session, 1)
        })
        .unwrap();
}

/// The served key and carrier of each of reply e1's calls, from the read facts and the
/// display rows, and of the notice on e3 that rode the call's result.
async fn served_keys(rig: &Rig) -> Vec<Value> {
    let facts = rig
        .call(
            "session.read",
            json!({"from_ordinal": 1, "include_display_facts": true}),
        )
        .await
        .unwrap();
    let display = rig
        .history(json!({"from_ordinal": 1, "limit": 10, "form": "display"}))
        .await
        .unwrap();
    let keyed = |value: &Value| json!([value["call_key"], value["call_carrier"]]);
    let reply = by_mid(&facts, "e1");
    let mut served: Vec<Value> = reply["tool_times"]
        .as_array()
        .unwrap()
        .iter()
        .chain(reply["tool_calls"].as_array().unwrap())
        .map(keyed)
        .collect();
    served.extend(
        by_mid(&display, "e1")["row"]["parts"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|part| part["type"] == "tool_call")
            .map(keyed),
    );
    served.push(keyed(&by_mid(&facts, "e3")["notices"][0]));
    served.push(keyed(&by_mid(&display, "e3")["row"]["notices"][0]));
    served
}

/// A call in an entry the session's previous runner held before it moved here keeps the
/// key that runner gave it, `<reply entry id>/<call id>`, and names that runner as its
/// carrier wherever its key is served (llm-runner `call_identity.imported_call_carrier`).
/// A call in an entry stored after the move has this module's key and no carrier.
#[tokio::test]
async fn a_moved_sessions_calls_keep_their_old_keys_and_name_their_carrier() {
    let rig = tool_step().await;
    let carried = |key: &str| json!([key, "thalamus-pi"]);
    let own = |key: &str| json!([key, null]);
    // The old runner held the entries up to e1, the reply making both calls.
    imported_through(&rig, "e1");
    assert_eq!(
        served_keys(&rig).await,
        [
            carried("e1/call_0"),
            carried("e1/call_1"),
            carried("e1/call_0"),
            carried("e1/call_1"),
            carried("e1/call_0"),
            carried("e1/call_1"),
            carried("e1/call_1"),
            carried("e1/call_1"),
        ]
    );
    // The old runner held only e0: e1 was stored here, so its calls are this module's.
    imported_through(&rig, "e0");
    assert_eq!(
        served_keys(&rig).await,
        [
            own("s1/e1/call_0"),
            own("s1/e1/call_1"),
            own("s1/e1/call_0"),
            own("s1/e1/call_1"),
            own("s1/e1/call_0"),
            own("s1/e1/call_1"),
            own("s1/e1/call_1"),
            own("s1/e1/call_1"),
        ]
    );
}
