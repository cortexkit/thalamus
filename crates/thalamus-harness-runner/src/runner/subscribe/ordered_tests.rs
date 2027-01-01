use super::*;
use crate::bridge::shim_v4::{block_started, BlockMessage, EventBatch};

mod lock_order;

const REPLY: &str = "m_reply";

async fn ready(harness: &'static str) -> (stand_in::Fixture, Binding) {
    let f = stand_in::fixture_for(harness);
    let mut owner = stand_in::owner();
    owner.identity = subc_protocol::BindIdentity::new(harness, "s1");
    f.call(
        &owner,
        "session.send",
        json!({"prompt":"hello", "send_id":"block-test",
        "model":{"provider":"anthropic","model":"claude-opus-5"}}),
    )
    .await
    .unwrap();
    let reference = owner.session_ref().unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    (f, owner)
}

async fn ingest(f: &stand_in::Fixture, owner: &Binding, batch: Vec<Value>) {
    f.runner
        .ingest_events(
            &owner.session_ref().unwrap(),
            EventBatch { batch, gap: false },
        )
        .await
        .unwrap();
}

async fn end_display(f: &stand_in::Fixture, owner: &Binding) {
    ingest(f, owner, vec![crate::bridge::shim_v4::display_ended(REPLY)]).await;
}

async fn store_native(f: &stand_in::Fixture, owner: &Binding, body: Value) {
    let mid = body["id"].as_str().unwrap().to_owned();
    let reference = owner.session_ref().unwrap();
    let lineage = f.runner.session(&reference).unwrap().unwrap().lineage;
    f.host.push(body.clone());
    // The stand-in's prompt is OpenCode-shaped. Report just the native row that
    // the test supplies rather than asking it to catch up from the fake prompt.
    let batch = serde_json::from_value(json!({"lineage":lineage, "steps":[], "messages":[
        {"mid":mid, "digest":store::transcript::digest(&body), "message":body, "tags":[]}
    ]}))
    .unwrap();
    let ack = f
        .runner
        .batch_read_at(&reference, batch, f.runner.dispatch_mark())
        .await
        .unwrap();
    assert!(ack.assigned.iter().any(|entry| entry.mid == mid), "{ack:?}");
}

fn enable_block_order(f: &stand_in::Fixture) {
    set_block_order(f, true);
}

fn set_block_order(f: &stand_in::Fixture, enabled: bool) {
    *f.runner.block_order_for_test.lock().unwrap() = Some(enabled);
}

async fn ordered(f: &stand_in::Fixture, owner: &Binding, params: Value) -> Subscription {
    enable_block_order(f);
    f.runner.subscribe(owner, &params).await.unwrap()
}

fn control(event: Value) -> Value {
    json!({"kind":"control", "role":"assistant", "event":event})
}

fn text(position: u32, text: &str) -> Value {
    json!({"kind":"display", "event":{"type":"text_delta", "mid":REPLY,
        "part":position.to_string(), "delta":text}})
}

fn events(f: &stand_in::Fixture, sub: &mut Subscription) -> Vec<Value> {
    f.runner
        .poll(sub)
        .unwrap()
        .into_iter()
        .map(|frame| {
            cortexkit_role_llm_runner::live::LiveEvent::decode_strict(&frame["event"])
                .unwrap_or_else(|error| panic!("{error:?}: {frame}"));
            frame["event"].clone()
        })
        .collect()
}

fn stamps(events: &[Value]) -> Vec<(&str, Option<u64>)> {
    events
        .iter()
        .map(|event| (event["type"].as_str().unwrap(), event["order"].as_u64()))
        .collect()
}

#[tokio::test]
async fn block_order_is_a_boolean_and_requires_the_declared_capability() {
    let (f, owner) = ready(crate::runner::host::OPENCODE2).await;
    assert!(super::super::declared_host_groups(owner.harness()).contains(&groups::BLOCK_ORDER));
    assert!(
        !super::super::declared_host_groups_with_block_order(owner.harness(), false)
            .contains(&groups::BLOCK_ORDER)
    );
    assert!(
        super::super::declared_host_groups_with_block_order(owner.harness(), true)
            .contains(&groups::BLOCK_ORDER)
    );
    set_block_order(&f, false);
    let undeclared = f
        .runner
        .subscribe(&owner, &json!({"block_order":true}))
        .await
        .unwrap_err();
    assert_eq!(undeclared.code, "invalid_params");
    assert_eq!(undeclared.detail.unwrap()["field"], "block_order");
    enable_block_order(&f);
    for bad in [json!(null), json!("true")] {
        let err = f
            .runner
            .subscribe(&owner, &json!({"block_order":bad}))
            .await
            .unwrap_err();
        assert_eq!(err.code, "invalid_params");
        assert_eq!(err.detail.unwrap()["field"], "block_order");
    }
    assert!(
        !f.runner
            .subscribe(&owner, &json!({"block_order":false}))
            .await
            .unwrap()
            .block_order
    );
    assert!(
        ordered(&f, &owner, json!({"block_order":true}))
            .await
            .block_order
    );
}

#[tokio::test]
async fn block_order_holds_a_later_part_and_preserves_legacy_bytes() {
    let (f, owner) = ready(crate::runner::host::OPENCODE2).await;
    let mut plain = f
        .runner
        .subscribe(&owner, &json!({"block_order":false}))
        .await
        .unwrap();
    let mut opted = ordered(&f, &owner, json!({"block_order":true})).await;
    ingest(
        &f,
        &owner,
        vec![
            block_started(BlockMessage::Mid(REPLY), 1, "text", None),
            text(1, "second"),
        ],
    )
    .await;
    assert!(events(&f, &mut opted).is_empty());
    let legacy = f.runner.poll(&mut plain).unwrap();
    assert_eq!(
        serde_json::to_string(&legacy).unwrap(),
        r#"[{"event":{"delta":"second","message_id":"","mid":"m_reply","part":"1","type":"text_delta"},"kind":"display","seq":1}]"#
    );

    ingest(
        &f,
        &owner,
        vec![block_started(
            BlockMessage::Mid(REPLY),
            0,
            "reasoning",
            None,
        )],
    )
    .await;
    assert_eq!(
        stamps(&events(&f, &mut opted)),
        vec![
            ("block_started", Some(0)),
            ("block_started", Some(1)),
            ("text_delta", Some(1))
        ]
    );
    assert!(f.runner.poll(&mut plain).unwrap().is_empty());

    let before = f.runner.poll(&mut plain).unwrap();
    assert!(before.is_empty());
    ingest(
        &f,
        &owner,
        (2..300)
            .map(|pos| block_started(BlockMessage::Mid(REPLY), pos, "text", None))
            .collect(),
    )
    .await;
    assert!(
        f.runner.poll(&mut plain).unwrap().is_empty(),
        "starts must not make legacy readers lag"
    );
}

#[tokio::test]
async fn block_order_attach_announces_zero_delta_blocks_and_replays_numeric_parts() {
    let (f, owner) = ready(crate::runner::host::OPENCODE2).await;
    enable_block_order(&f);
    let mut batch = (0..=10)
        .map(|pos| block_started(BlockMessage::Mid(REPLY), pos, "text", None))
        .collect::<Vec<_>>();
    batch.extend([text(10, "ten"), text(2, "two")]);
    ingest(&f, &owner, batch).await;
    let mut attachment = ordered(&f, &owner, json!({"from":"live", "block_order":true})).await;
    let snapshot = events(&f, &mut attachment);
    let expected = std::iter::once(("display_reset", None))
        .chain((0..=10).map(|n| ("block_started", Some(n))))
        .chain([("text_delta", Some(2)), ("text_delta", Some(10))])
        .collect::<Vec<_>>();
    assert_eq!(stamps(&snapshot), expected);

    ingest(
        &f,
        &owner,
        vec![
            json!({"kind":"display", "event":{"type":"display_reset"}}),
            text(0, "rewritten"),
        ],
    )
    .await;
    assert_eq!(
        stamps(&events(&f, &mut attachment)),
        vec![("display_reset", None)]
    );
    ingest(
        &f,
        &owner,
        vec![block_started(BlockMessage::Mid(REPLY), 0, "text", None)],
    )
    .await;
    assert_eq!(
        stamps(&events(&f, &mut attachment)),
        vec![("block_started", Some(0)), ("text_delta", Some(0))]
    );
}

#[tokio::test]
async fn block_order_stores_a_hole_and_replays_the_same_tool_order() {
    let (f, owner) = ready(crate::runner::host::OPENCODE2).await;
    let reference = owner.session_ref().unwrap();
    let mut follow = ordered(&f, &owner, json!({"block_order":true})).await;
    ingest(&f, &owner, vec![
        control(json!({"type":"message_started", "mid":REPLY})),
        block_started(BlockMessage::Mid(REPLY), 0, "text", None),
        block_started(BlockMessage::Mid(REPLY), 2, "tool_call", Some(("call_1", "read"))),
        control(json!({"type":"tool_started", "mid":REPLY, "tool_call_id":"call_1", "name":"read", "arguments":{}})),
    ]).await;
    assert_eq!(
        stamps(&events(&f, &mut follow)),
        vec![("message_started", None), ("block_started", Some(0))]
    );
    let before_call = follow.after.clone().unwrap();
    ingest(
        &f,
        &owner,
        vec![block_started(
            BlockMessage::Mid(REPLY),
            1,
            "reasoning",
            None,
        )],
    )
    .await;
    assert_eq!(
        stamps(&events(&f, &mut follow)),
        vec![
            ("block_started", Some(1)),
            ("block_started", Some(2)),
            ("tool_started", Some(2))
        ]
    );

    f.host.push(json!({"id":REPLY, "type":"assistant", "time":{"created":1230,"completed":1240}, "finish":"stop", "content":[
        {"type":"text", "text":"hello"},
        {"type":"tool", "id":"call_1", "name":"read", "time":{"created":1231,"ran":1234,"completed":1239},
            "state":{"status":"completed", "input":{}, "content":[{"type":"text", "text":"ok"}]}}
    ]}));
    end_display(&f, &owner).await;
    f.observe(&reference).await;
    assert_eq!(f.runner.block_order_mismatches(), 0);
    assert_eq!(
        f.runner
            .store
            .snapshot(&reference, |tx| tx.block_orders(REPLY))
            .unwrap(),
        Some(vec![0, 2])
    );
    assert!(events(&f, &mut follow)
        .iter()
        .all(|e| e["type"] != "block_started"));
    let mut resume = ordered(
        &f,
        &owner,
        json!({"from":before_call.to_head(), "block_order":true}),
    )
    .await;
    let replayed = events(&f, &mut resume);
    assert!(
        stamps(&replayed).contains(&("tool_started", Some(2))),
        "{replayed:?}"
    );
    assert!(!stamps(&replayed)
        .iter()
        .any(|(kind, _)| *kind == "block_started"));

    let facts = f
        .call(
            &owner,
            "session.read",
            json!({"include_display_facts":true}),
        )
        .await
        .unwrap();
    let reply = facts["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["mid"] == REPLY)
        .unwrap();
    assert_eq!(
        reply["part_orders"],
        json!([{"part":"0", "order":0}, {"part":"1", "order":2}])
    );
    let raw = f.call(&owner, "session.read", json!({})).await.unwrap();
    assert!(raw["messages"]
        .as_array()
        .unwrap()
        .iter()
        .all(|row| row.get("part_orders").is_none()));
    f.runner
        .store
        .write(&reference, |tx| tx.erase_session_tables())
        .unwrap();
    assert_eq!(
        f.runner
            .store
            .snapshot(&reference, |tx| tx.block_orders(REPLY))
            .unwrap(),
        None
    );
}

#[tokio::test]
async fn block_order_storage_announces_unseen_parts_and_reports_a_mismatch_once() {
    let (f, owner) = ready(crate::runner::host::OPENCODE2).await;
    let reference = owner.session_ref().unwrap();
    let mut follow = ordered(&f, &owner, json!({"block_order":true})).await;
    ingest(
        &f,
        &owner,
        vec![
            block_started(BlockMessage::Mid(REPLY), 0, "reasoning", None),
            text(1, "held until storage"),
        ],
    )
    .await;
    assert_eq!(
        stamps(&events(&f, &mut follow)),
        vec![("block_started", Some(0))]
    );
    f.host.push(json!({"id":REPLY,"type":"assistant", "time":{"created":1230,"completed":1240},
        "finish":"stop", "content":[{"type":"text", "text":""},{"type":"text","text":"held until storage"}]}));
    end_display(&f, &owner).await;
    f.observe(&reference).await;
    let seen = events(&f, &mut follow);
    let relevant: Vec<_> = seen
        .into_iter()
        .filter(|e| e["mid"] == REPLY && e["type"] != "message_started")
        .collect();
    // Neither stored text matches the announced reasoning block, so both get fresh
    // orders above it. The held words at host position 1 are not proven to belong to
    // either stored part, so they are not sent; the reader takes the stored text.
    assert_eq!(
        stamps(&relevant),
        vec![
            ("block_started", Some(1)),
            ("block_started", Some(2)),
            ("message_finished", None)
        ]
    );
    assert_eq!(f.runner.block_order_mismatches(), 1);
    assert_eq!(
        f.runner
            .store
            .snapshot(&reference, |tx| tx.block_orders(REPLY))
            .unwrap(),
        Some(vec![1, 2])
    );
    let facts = f
        .call(
            &owner,
            "session.read",
            json!({"include_display_facts":true}),
        )
        .await
        .unwrap();
    let row = facts["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["mid"] == REPLY)
        .unwrap();
    assert_eq!(
        row["part_orders"],
        json!([{"part":"0", "order":1}, {"part":"1", "order":2}])
    );
}

#[tokio::test]
async fn block_order_rekeys_before_or_after_storage_without_announcing_twice() {
    for store_first in [false, true] {
        let (f, owner) = ready(crate::runner::host::PI).await;
        let reference = owner.session_ref().unwrap();
        let mut live = ordered(&f, &owner, json!({"block_order":true, "live_ids":true})).await;
        let mut named = ordered(&f, &owner, json!({"block_order":true})).await;
        ingest(&f, &owner, vec![
            block_started(BlockMessage::LiveId("live-1"), 0, "reasoning", None),
            block_started(BlockMessage::LiveId("live-1"), 1, "text", None),
            json!({"kind":"display", "event":{"type":"text_delta", "live_id":"live-1", "part":"1", "delta":"written"}}),
        ]).await;
        assert_eq!(
            stamps(&events(&f, &mut live)),
            vec![
                ("block_started", Some(0)),
                ("block_started", Some(1)),
                ("text_delta", Some(1))
            ]
        );
        assert!(events(&f, &mut named).is_empty());

        let stored = json!({"id":REPLY, "type":"message", "timestamp":"2026-03-19T13:22:13.025Z",
            "message":{"role":"assistant", "timestamp":1230,
            "content":[{"type":"text", "text":"written"}], "stopReason":"stop"}});
        if store_first {
            store_native(&f, &owner, stored.clone()).await;
            assert!(f.runner.message_stored(&reference, REPLY).unwrap());
            // Even a unique match is provisional until the last announcement arrives.
            assert_eq!(
                f.runner
                    .store
                    .snapshot(&reference, |tx| tx.block_orders(REPLY))
                    .unwrap(),
                None
            );
            assert_eq!(reply_orders(&f, &owner), json!([]));
            assert!(events(&f, &mut live).iter().all(|e| e["mid"] != REPLY));
        }
        ingest(
            &f,
            &owner,
            vec![control(
                json!({"type":"message_started", "mid":REPLY, "live_id":"live-1"}),
            )],
        )
        .await;
        if !store_first {
            store_native(&f, &owner, stored).await;
        }
        ingest(
            &f,
            &owner,
            vec![control(
                json!({"type":"message_finished", "mid":REPLY, "display_ended":true}),
            )],
        )
        .await;
        let reply = |sub: &mut Subscription| {
            events(&f, sub)
                .into_iter()
                .filter(|e| e["mid"] == REPLY)
                .collect::<Vec<_>>()
        };
        assert_eq!(
            stamps(&reply(&mut live)),
            vec![("message_started", None), ("message_finished", None)]
        );
        assert_eq!(
            stamps(&reply(&mut named)),
            vec![
                ("message_started", None),
                ("block_started", Some(0)),
                ("block_started", Some(1)),
                ("text_delta", Some(1)),
                ("message_finished", None)
            ]
        );
        assert_eq!(
            f.runner
                .store
                .snapshot(&reference, |tx| tx.block_orders(REPLY))
                .unwrap(),
            Some(vec![1])
        );
    }
}

#[tokio::test]
async fn block_order_attach_reannounces_stored_survivors_but_a_new_draft_resets_alone() {
    let (f, owner) = ready(crate::runner::host::CLAUDE_CODE).await;
    let reference = owner.session_ref().unwrap();
    let mut follow = ordered(&f, &owner, json!({"block_order":true})).await;
    ingest(
        &f,
        &owner,
        vec![
            block_started(BlockMessage::Mid(REPLY), 0, "reasoning", None),
            block_started(
                BlockMessage::Mid(REPLY),
                1,
                "tool_call",
                Some(("call_1", "read")),
            ),
            json!({"kind":"display", "event":{"type":"tool_input_delta", "mid":REPLY,
            "part":"1", "tool_call_id":"call_1", "tool_name":"read", "delta":"{}"}}),
        ],
    )
    .await;
    assert_eq!(
        stamps(&events(&f, &mut follow)),
        vec![
            ("block_started", Some(0)),
            ("block_started", Some(1)),
            ("tool_input_delta", Some(1))
        ]
    );
    end_display(&f, &owner).await;
    store_native(
        &f,
        &owner,
        json!({"id":REPLY, "role":"assistant", "content":[
            {"type":"tool_use", "name":"read", "id":"call_1", "input":{}}
        ]}),
    )
    .await;
    assert_eq!(
        f.runner
            .store
            .snapshot(&reference, |tx| tx.block_orders(REPLY))
            .unwrap(),
        Some(vec![1])
    );
    // The stand-in doesn't link its OpenCode-shaped prompt to the Claude reply.
    // Set the open call's run so the subscriber sees it as part of the current step.
    f.runner
        .store
        .write(&reference, |tx| {
            let mut run = tx
                .live_runs::<RunRecord>()?
                .pop()
                .expect("the prompt has a run");
            if run.state != "active" {
                run.state = "active".into();
                tx.put_run_state(&run.run_id, &run)?;
            }
            let (_, mut transport) = tx.transport()?;
            assert_eq!(transport[ANTHROPIC_CALLS]["call_1"]["mid"], REPLY);
            transport[ANTHROPIC_CALLS]["call_1"]["run"] = json!(run.run_id);
            tx.put_transport(&transport)?;
            Ok(())
        })
        .unwrap();
    let mut attach = ordered(&f, &owner, json!({"from":"live", "block_order":true})).await;
    let snapshot = events(&f, &mut attach);
    assert_eq!(
        stamps(&snapshot),
        vec![
            ("message_started", None),
            ("tool_started", Some(1)),
            ("message_finished", None),
            ("display_reset", None),
            ("block_started", Some(1))
        ]
    );
    assert_eq!(snapshot.last().unwrap()["tool_call_id"], "call_1");

    ingest(&f, &owner, vec![block_started(BlockMessage::Mid("another"), 0, "text", None),
        json!({"kind":"display", "event":{"type":"text_delta", "mid":"another", "part":"0", "delta":"withdrawn"}})]).await;
    events(&f, &mut attach);
    ingest(
        &f,
        &owner,
        vec![json!({"kind":"display", "event":{"type":"display_reset"}})],
    )
    .await;
    let rebuilt = events(&f, &mut attach);
    assert_eq!(stamps(&rebuilt), vec![("display_reset", None)]);
}

/// Claude Code stores a reply before its tools run, and its live words are gone then. A reader
/// that attaches while a tool runs still gets the step as it stands.
#[tokio::test]
async fn an_attach_while_a_tool_runs_has_the_stored_replys_words() {
    let (f, owner) = ready(crate::runner::host::CLAUDE_CODE).await;
    let reference = owner.session_ref().unwrap();
    let content = json!([{"type": "text", "text": "Let me look."},
        {"type": "tool_use", "name": "read", "id": "call_1", "input": {}}]);
    let reply = json!({"id": REPLY, "role": "assistant", "content": content});
    store_native(&f, &owner, reply).await;
    hold_claude_call_in_flight(&f, &reference, "call_1");
    let last = f.runner.store.last_cursor(&reference).unwrap().unwrap();
    for from in [json!("live"), json!("start"), json!(last.to_head())] {
        let mut attach = ordered(&f, &owner, json!({ "from": from })).await;
        // The replay from the start has run records, too, which aren't events.
        let frames = f.runner.poll(&mut attach).unwrap();
        let snapshot: Vec<_> = frames.iter().map(|frame| &frame["event"]).collect();
        let at = snapshot
            .iter()
            .position(|event| event["type"] == "display_reset")
            .expect("the snapshot of a step in flight opens with a reset");
        let started = |event: &&Value| event["type"] == "tool_started";
        // A reader that goes on from its cursor has the controls already.
        let goes_on = from.is_object();
        assert!(
            goes_on || snapshot[..at].iter().any(started),
            "{snapshot:?}"
        );
        let [words] = &snapshot[at + 1..] else {
            panic!("not just the reply's words: {snapshot:?}");
        };
        assert_eq!(words["type"], "text_delta");
        assert_eq!(
            (&words["mid"], &words["delta"]),
            (&json!(REPLY), &json!("Let me look."))
        );
    }
    let request = serde_json::from_value(json!({"from": "live", "lanes": ["control"]})).unwrap();
    let mut control = f.runner.subscribe(&owner, &request).await.unwrap();
    let quiet = f.runner.poll(&mut control).unwrap();
    assert!(
        quiet.iter().all(|frame| frame["kind"] == "control"),
        "{quiet:?}"
    );
}

#[test]
fn block_order_ambiguous_deletion_keeps_position_and_reordering_is_unrepairable() {
    use crate::runner::block_order::{reconcile, Block};
    let block = |kind, call| Block::from_start(&json!({"block":kind, "tool_call_id":call}));
    let text = block("text", None);
    let call_a = block("tool_call", Some("a"));
    let call_b = block("tool_call", Some("b"));
    let same_kind = BTreeMap::from([(0, text.clone()), (1, text.clone())]);
    // Two announced texts and one stored: the stored one takes the first candidate.
    assert_eq!(
        reconcile(&same_kind, &vec![("0".into(), text)], |_| None),
        (vec![0], false)
    );
    let observed = BTreeMap::from([(0, call_a.clone()), (1, call_b.clone())]);
    let reordered = vec![("0".into(), call_b.clone()), ("1".into(), call_a)];
    // Call ids force both matches, and they can't stay ascending: no orders at all.
    assert_eq!(reconcile(&observed, &reordered, |_| None), (vec![], true));
    assert_eq!(
        reconcile(&observed, &vec![("0".into(), call_b)], |_| None),
        (vec![1], false)
    );
}

#[test]
fn block_order_an_unmatched_part_before_a_match_is_unrepairable() {
    use crate::runner::block_order::{reconcile, Block};
    let block = |kind, call| Block::from_start(&json!({"block":kind, "tool_call_id":call}));
    let live = BTreeMap::from([(0, block("text", None)), (1, block("tool_call", Some("c")))]);
    let stored = vec![
        ("0".into(), block("reasoning", None)),
        ("1".into(), block("text", None)),
        ("2".into(), block("tool_call", Some("c"))),
    ];
    assert_eq!(reconcile(&live, &stored, |_| None), (vec![], true));
    // The same unseen part after every match keeps its own position: no block was
    // announced there, so the identity agrees with everything announced.
    let stored = vec![
        ("0".into(), block("text", None)),
        ("1".into(), block("tool_call", Some("c"))),
        ("2".into(), block("reasoning", None)),
    ];
    assert_eq!(reconcile(&live, &stored, |_| None), (vec![0, 1, 2], false));
    // Past a hole, an unseen part goes above every announced block.
    let stored = vec![
        ("0".into(), block("tool_call", Some("c"))),
        ("1".into(), block("reasoning", None)),
    ];
    assert_eq!(reconcile(&live, &stored, |_| None), (vec![1, 2], true));
}

async fn assert_empty_text_hole(harness: &'static str, native: Value) {
    let (f, owner) = ready(harness).await;
    let mut follow = ordered(&f, &owner, json!({"block_order":true})).await;
    ingest(
        &f,
        &owner,
        vec![
            block_started(BlockMessage::Mid(REPLY), 0, "text", None),
            block_started(BlockMessage::Mid(REPLY), 1, "text", None),
            text(1, "kept words"),
            block_started(
                BlockMessage::Mid(REPLY),
                2,
                "tool_call",
                Some(("call_1", "echo")),
            ),
        ],
    )
    .await;
    assert_eq!(
        stamps(&events(&f, &mut follow)),
        vec![
            ("block_started", Some(0)),
            ("block_started", Some(1)),
            ("text_delta", Some(1)),
            ("block_started", Some(2)),
        ]
    );
    end_display(&f, &owner).await;
    store_native(&f, &owner, native).await;
    let orders = f
        .runner
        .store
        .snapshot(&owner.session_ref().unwrap(), |tx| tx.block_orders(REPLY))
        .unwrap();
    assert_eq!(
        orders,
        Some(vec![1, 2]),
        "{harness} must keep the original orders after dropping the empty block"
    );
    assert_eq!(f.runner.block_order_mismatches(), 0);
}

#[tokio::test]
async fn block_order_empty_text_hole_claude_code() {
    assert_empty_text_hole(
        crate::runner::host::CLAUDE_CODE,
        json!({"id":REPLY,
        "role":"assistant", "content":[{"type":"text", "text":"kept words"},
        {"type":"tool_use", "name":"echo", "id":"call_1", "input":{}}]}),
    )
    .await;
}

fn claude_reply() -> Value {
    json!({"id":REPLY, "role":"assistant", "content":[
        {"type":"text", "text":""}, {"type":"text", "text":"Calling echo now."},
        {"type":"tool_use", "name":"echo", "id":"call_1", "input":{}}]})
}

async fn announce_two_texts_and_call(f: &stand_in::Fixture, owner: &Binding) {
    ingest(
        f,
        owner,
        vec![
            block_started(BlockMessage::Mid(REPLY), 0, "text", None),
            block_started(BlockMessage::Mid(REPLY), 1, "text", None),
            block_started(
                BlockMessage::Mid(REPLY),
                2,
                "tool_call",
                Some(("call_1", "echo")),
            ),
        ],
    )
    .await;
    end_display(f, owner).await;
}

fn reply_orders(f: &stand_in::Fixture, owner: &Binding) -> Value {
    let reference = owner.session_ref().unwrap();
    let session = f.runner.session(&reference).unwrap().unwrap();
    // Test the read projection of the committed seal without asking the stand-in
    // to observe its OpenCode-shaped prompt as native Claude Code or Pi history.
    let row = f
        .runner
        .store
        .snapshot(&reference, |tx| tx.entry_by_mid(&session.lineage, REPLY))
        .unwrap()
        .unwrap();
    let page = f
        .runner
        .read_block_order_page(&reference, &session, &[row.ordinal], true);
    json!(f.runner.read_part_orders(
        &reference,
        &session,
        REPLY,
        &row.role,
        &serde_json::from_str(&row.raw).unwrap(),
        page.as_ref(),
    ))
}

async fn replace_claude_reply(f: &stand_in::Fixture, owner: &Binding, body: Value) {
    let reference = owner.session_ref().unwrap();
    let session = f.runner.session(&reference).unwrap().unwrap();
    let (_, ordinal) = f
        .runner
        .first_on_line(&reference, &[REPLY.into()])
        .unwrap()
        .unwrap();
    let first = f
        .runner
        .store
        .snapshot(&reference, |tx| {
            Ok(tx.entry_catalog(&session.lineage)?.first_ordinal)
        })
        .unwrap();
    let count = usize::try_from(ordinal - first).unwrap();
    let batch = serde_json::from_value(json!({"lineage":session.lineage, "steps":[], "messages":[
        {"mid":REPLY, "digest":store::transcript::digest(&body), "message":body, "tags":[]}
    ]}))
    .unwrap();
    f.runner
        .replace_after_prefix(
            &reference,
            count,
            batch,
            BTreeMap::new(),
            f.runner.dispatch_mark(),
        )
        .await
        .unwrap();
    let after = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(
        after.lineage, session.lineage,
        "must exercise the in-place cut"
    );
    assert_eq!(after.history_version, session.history_version + 1);
}

#[tokio::test]
async fn block_order_claude_rewrite_keeps_sealed_orders() {
    let (f, owner) = ready(crate::runner::host::CLAUDE_CODE).await;
    enable_block_order(&f);
    let mut body = claude_reply();
    announce_two_texts_and_call(&f, &owner).await;
    store_native(&f, &owner, body.clone()).await;
    assert_eq!(
        reply_orders(&f, &owner),
        json!([
            {"part":"0", "order":0}, {"part":"1", "order":1}, {"part":"2", "order":2}
        ])
    );

    body["content"].as_array_mut().unwrap().remove(0);
    replace_claude_reply(&f, &owner, body.clone()).await;
    assert_eq!(
        reply_orders(&f, &owner),
        json!([
            {"part":"0", "order":1}, {"part":"1", "order":2}
        ])
    );
    assert_eq!(f.runner.block_order_mismatches(), 0);

    body["content"].as_array_mut().unwrap().remove(0);
    replace_claude_reply(&f, &owner, body).await;
    assert_eq!(reply_orders(&f, &owner), json!([{"part":"0", "order":2}]));
    assert_eq!(f.runner.block_order_mismatches(), 0);
}

/// Antigravity writes the last line break of a reply's text after the reply is finished.
#[tokio::test]
async fn block_order_rewrite_changing_only_words_keeps_sealed_orders() {
    let (f, owner) = ready(crate::runner::host::CLAUDE_CODE).await;
    enable_block_order(&f);
    let mut body = claude_reply();
    announce_two_texts_and_call(&f, &owner).await;
    store_native(&f, &owner, body.clone()).await;
    body["content"].as_array_mut().unwrap().remove(0);
    replace_claude_reply(&f, &owner, body.clone()).await;

    body["content"][0]["text"] = json!("Calling echo now.\n");
    replace_claude_reply(&f, &owner, body).await;
    assert_eq!(
        reply_orders(&f, &owner),
        json!([{"part":"0", "order":1}, {"part":"1", "order":2}])
    );
    assert_eq!(f.runner.block_order_mismatches(), 0);
}

#[tokio::test]
async fn block_order_rewrite_adding_a_part_gives_it_a_fresh_order_and_counts_once() {
    let (f, owner) = ready(crate::runner::host::CLAUDE_CODE).await;
    enable_block_order(&f);
    let mut body = claude_reply();
    announce_two_texts_and_call(&f, &owner).await;
    store_native(&f, &owner, body.clone()).await;

    let content = body["content"].as_array_mut().unwrap();
    content.remove(0);
    content.push(json!({"type":"text", "text":"new"}));
    replace_claude_reply(&f, &owner, body).await;
    assert_eq!(f.runner.block_order_mismatches(), 1);
    // The survivors keep orders 1 and 2; the added text goes above them.
    for _ in 0..2 {
        assert_eq!(
            reply_orders(&f, &owner),
            json!([
                {"part":"0", "order":1}, {"part":"1", "order":2}, {"part":"2", "order":3}
            ])
        );
    }
    assert_eq!(f.runner.block_order_mismatches(), 1);
}

#[tokio::test]
async fn block_order_rewrite_inserting_before_survivors_serves_no_orders() {
    let (f, owner) = ready(crate::runner::host::CLAUDE_CODE).await;
    enable_block_order(&f);
    let mut body = claude_reply();
    announce_two_texts_and_call(&f, &owner).await;
    store_native(&f, &owner, body.clone()).await;

    // The new text has no match and sits before the surviving texts and call.
    let content = body["content"].as_array_mut().unwrap();
    content.insert(0, json!({"type":"text", "text":"new"}));
    replace_claude_reply(&f, &owner, body).await;
    assert_eq!(f.runner.block_order_mismatches(), 1);
    assert_eq!(reply_orders(&f, &owner), json!([]));
    assert_eq!(
        f.runner
            .store
            .snapshot(&owner.session_ref().unwrap(), |tx| tx.block_orders(REPLY))
            .unwrap(),
        Some(vec![])
    );
}

#[tokio::test]
async fn block_order_rewrite_leaves_a_message_without_a_row_unordered() {
    let (f, owner) = ready(crate::runner::host::CLAUDE_CODE).await;
    set_block_order(&f, false);
    let reference = owner.session_ref().unwrap();
    let mut body = claude_reply();
    store_native(&f, &owner, body.clone()).await;

    enable_block_order(&f);
    body["content"].as_array_mut().unwrap().remove(0);
    replace_claude_reply(&f, &owner, body).await;
    assert!(!f
        .runner
        .store
        .snapshot(&reference, |tx| tx.has_block_orders(REPLY))
        .unwrap());
    assert_eq!(reply_orders(&f, &owner), json!([]));
    assert_eq!(f.runner.block_order_mismatches(), 0);
}

#[tokio::test]
async fn block_order_opencode2_content_updated_keeps_sealed_orders() {
    let (f, owner) = ready(crate::runner::host::OPENCODE2).await;
    enable_block_order(&f);
    let reference = owner.session_ref().unwrap();
    let mut body = assistant(
        REPLY,
        json!([
            {"type":"text", "text":""}, {"type":"text", "text":"kept words"},
            {"type":"tool", "name":"echo", "id":"call_1", "state":{"status":"completed",
                "input":{}, "content":[{"type":"text", "text":"ok"}]}}
        ]),
    );
    announce_two_texts_and_call(&f, &owner).await;
    store_native(&f, &owner, body.clone()).await;
    body["content"].as_array_mut().unwrap().remove(0);
    assert!(f
        .runner
        .refresh_opencode2_edits(&reference, &[(REPLY.into(), Some(body))], false)
        .await
        .unwrap());
    assert_eq!(
        reply_orders(&f, &owner),
        json!([
            {"part":"0", "order":1}, {"part":"1", "order":2}
        ])
    );
    assert_eq!(f.runner.block_order_mismatches(), 0);
}

#[tokio::test]
async fn block_order_pi_context_edit_keeps_sealed_orders_across_cut() {
    use crate::runner::host_journal::{LineCutDone, PiHostFacts, PiReplay};

    let (f, owner) = ready(crate::runner::host::PI).await;
    enable_block_order(&f);
    let reference = owner.session_ref().unwrap();
    let mut native = json!({"id":REPLY, "type":"message", "timestamp":"2026-03-19T13:22:13.025Z",
        "message":{"role":"assistant", "timestamp":1230, "stopReason":"stop", "content":[
            {"type":"text", "text":""}, {"type":"text", "text":"kept words"},
            {"type":"toolCall", "name":"echo", "id":"call_1", "arguments":{}}]}});
    announce_two_texts_and_call(&f, &owner).await;
    store_native(&f, &owner, native.clone()).await;
    let (_, at) = f
        .runner
        .first_on_line(&reference, &[REPLY.into()])
        .unwrap()
        .unwrap();
    let LineCutDone::Cut(removed) = f.runner.cut_line_from(&reference, at).await.unwrap() else {
        panic!("must exercise Pi's separate cut and append writes");
    };
    assert_eq!(removed, [REPLY]);
    let raw = native.clone();
    native["message"]["content"]
        .as_array_mut()
        .unwrap()
        .remove(0);
    let edit = json!({"type":"context_edit", "id":"edit", "parentId":REPLY,
        "targetId":REPLY, "replacement":{"content":native["message"]["content"]}});
    let lineage = f.runner.session(&reference).unwrap().unwrap().lineage;
    let batch = serde_json::from_value(json!({"lineage":lineage, "steps":[], "messages":[
        {"mid":REPLY, "digest":store::transcript::digest(&raw), "message":raw, "edit":edit, "tags":[]}
    ]})).unwrap();
    let ack = f
        .runner
        .batch_with_host_facts(
            &reference,
            batch,
            None,
            f.runner.dispatch_mark(),
            PiHostFacts {
                publish: &|| {},
                replay: &Mutex::new(PiReplay::default()),
                promotion: None,
                cut_mids: &removed.into_iter().collect(),
                observes: true,
            },
        )
        .await
        .unwrap();
    assert!(
        ack.assigned.iter().any(|entry| entry.mid == REPLY),
        "{ack:?}"
    );
    assert_eq!(
        reply_orders(&f, &owner),
        json!([
            {"part":"0", "order":1}, {"part":"1", "order":2}
        ])
    );
    assert_eq!(f.runner.block_order_mismatches(), 0);
}

#[tokio::test]
async fn block_order_empty_text_hole_pi() {
    assert_empty_text_hole(
        crate::runner::host::PI,
        json!({"id":REPLY, "type":"message",
        "timestamp":"2026-03-19T13:22:13.025Z", "message":{"role":"assistant",
        "content":[{"type":"text", "text":"kept words"},
        {"type":"toolCall", "name":"echo", "id":"call_1", "arguments":{}}]}}),
    )
    .await;
}

#[tokio::test]
async fn block_order_empty_text_hole_opencode2() {
    assert_empty_text_hole(
        crate::runner::host::OPENCODE2,
        json!({"id":REPLY, "type":"assistant",
        "time":{"created":1230,"completed":1240}, "finish":"stop", "content":[
        {"type":"text", "text":"kept words"},
        {"type":"tool", "name":"echo", "id":"call_1", "state":{"status":"completed",
            "input":{}, "content":[{"type":"text", "text":"ok"}]}}]}),
    )
    .await;
}

#[test]
fn block_order_partial_words_do_not_resolve_a_hole() {
    use crate::runner::block_order::{reconcile, stored, Block};
    let text = Block::from_start(&json!({"block":"text"}));
    let tool = Block::from_start(&json!({"block":"tool_call", "tool_call_id":"call_1"}));
    let live = BTreeMap::from([(0, text.clone()), (1, text), (2, tool)]);
    let parts = stored(
        crate::compaction::ANTHROPIC_SERIALIZER_PROFILE,
        &json!({
            "role":"assistant", "content":[{"type":"text", "text":"kept words"},
            {"type":"tool_use", "name":"echo", "id":"call_1", "input":{}}]
        }),
    )
    .unwrap();
    // The partial live words don't pick a text block, so the stored text takes the
    // first candidate by position. The call keeps the order announced for its id.
    assert_eq!(
        reconcile(&live, &parts, |order| (order == 1).then_some("kept")),
        (vec![0, 2], false)
    );
}

fn assistant(mid: &str, content: Value) -> Value {
    json!({"id":mid, "type":"assistant", "time":{"created":1230,"completed":1240},
        "finish":"stop", "content":content})
}

#[tokio::test]
async fn block_order_off_ignores_starts_and_never_projects_at_intake() {
    use crate::runner::block_order::{stored, PROJECTIONS};
    let (f, owner) = ready(crate::runner::host::OPENCODE2).await;
    set_block_order(&f, false);
    let reference = owner.session_ref().unwrap();
    let malformed = assistant("bad_reply", Value::Null);
    let profile = crate::compaction::OPENCODE2_SERIALIZER_PROFILE;
    assert!(stored(profile, &malformed).is_err());
    let before = PROJECTIONS.get();

    ingest(
        &f,
        &owner,
        vec![
            control(json!({"type":"message_started", "mid":REPLY})),
            block_started(BlockMessage::Mid(REPLY), 0, "reasoning", None),
            block_started(BlockMessage::Mid(REPLY), 1, "text", None),
            text(1, "surviving text"),
        ],
    )
    .await;
    let assert_no_ordered_state = || {
        let states = f.runner.live_events.lock().unwrap();
        let state = states.get(&reference).unwrap();
        assert!(!state.ordered.waiting_for_storage(REPLY));
    };
    assert_no_ordered_state();
    store_native(
        &f,
        &owner,
        assistant(REPLY, json!([{"type":"text", "text":"surviving text"}])),
    )
    .await;
    store_native(&f, &owner, malformed).await;
    assert_no_ordered_state();
    assert_eq!(PROJECTIONS.get(), before);
    assert_eq!(f.runner.block_order_mismatches(), 0);
    let rows = f
        .runner
        .store
        .snapshot(&reference, |tx| {
            tx.tx.query_row(
                "SELECT count(*) FROM thalamus_block_order WHERE session_ref=?1",
                [&reference],
                |row| row.get::<_, i64>(0),
            )
        })
        .unwrap();
    assert_eq!(rows, 0);
}

#[tokio::test]
async fn block_order_private_barriers_do_not_change_open_code_or_claude_reads_when_off() {
    for (harness, native) in [
        (
            crate::runner::host::OPENCODE2,
            assistant(REPLY, json!([{"type":"text", "text":"stored"}])),
        ),
        (crate::runner::host::CLAUDE_CODE, claude_reply()),
    ] {
        let (f, owner) = ready(harness).await;
        set_block_order(&f, false);
        let reference = owner.session_ref().unwrap();
        store_native(&f, &owner, native).await;
        let read = || {
            f.call(
                &owner,
                "session.read",
                json!({"include_display_facts":true}),
            )
        };
        // The stand-in's prompt is OpenCode-shaped. Only OpenCode can observe
        // this whole journal for a wire read; both hosts use the read projection.
        let before = if harness == crate::runner::host::OPENCODE2 {
            let page = read().await.unwrap();
            let reply = page["messages"]
                .as_array()
                .unwrap()
                .iter()
                .find(|message| message["mid"] == REPLY)
                .unwrap();
            assert!(reply.get("part_orders").is_none());
            Some(page)
        } else {
            None
        };
        assert_eq!(reply_orders(&f, &owner), json!([]));
        ingest(
            &f,
            &owner,
            vec![
                block_started(BlockMessage::Mid(REPLY), 0, "reasoning", None),
                crate::bridge::shim_v4::display_ended(REPLY),
            ],
        )
        .await;
        assert_eq!(reply_orders(&f, &owner), json!([]));
        if let Some(before) = before {
            assert_eq!(
                serde_json::to_string(&read().await.unwrap()["messages"]).unwrap(),
                serde_json::to_string(&before["messages"]).unwrap()
            );
        }
        assert!(f
            .runner
            .store
            .snapshot(&reference, |tx| Ok(
                tx.pending_displays()?.is_empty() && tx.block_orders(REPLY)?.is_none()
            ))
            .unwrap());
    }
}

#[tokio::test]
async fn block_order_projection_failure_does_not_block_storage_or_reads() {
    use crate::runner::block_order::{stored, PROJECTIONS};
    let (f, owner) = ready(crate::runner::host::OPENCODE2).await;
    let reference = owner.session_ref().unwrap();
    let mut follow = ordered(&f, &owner, json!({"block_order":true})).await;
    let body = assistant(REPLY, Value::Null);
    assert!(stored(crate::compaction::OPENCODE2_SERIALIZER_PROFILE, &body).is_err());
    let before = PROJECTIONS.get();
    ingest(
        &f,
        &owner,
        vec![block_started(
            BlockMessage::Mid(REPLY),
            0,
            "reasoning",
            None,
        )],
    )
    .await;
    end_display(&f, &owner).await;
    store_native(&f, &owner, body).await;
    assert_eq!(PROJECTIONS.get(), before + 1);
    assert_eq!(
        f.runner
            .store
            .snapshot(&reference, |tx| tx.block_orders(REPLY))
            .unwrap(),
        Some(vec![])
    );
    assert!(events(&f, &mut follow)
        .iter()
        .any(|e| e["type"] == "message_finished" && e["mid"] == REPLY));
    let page = f
        .call(
            &owner,
            "session.read",
            json!({"include_display_facts":true}),
        )
        .await
        .unwrap();
    let reply = page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["mid"] == REPLY)
        .unwrap();
    assert!(reply.get("part_orders").is_none());
    assert_eq!(reply["message"]["content"], Value::Null);
}

#[tokio::test]
async fn block_order_read_ignores_a_stale_row_after_an_edit() {
    let (f, owner) = ready(crate::runner::host::OPENCODE2).await;
    let reference = owner.session_ref().unwrap();
    let _follow = ordered(&f, &owner, json!({"block_order":true})).await;
    ingest(
        &f,
        &owner,
        vec![block_started(BlockMessage::Mid(REPLY), 0, "text", None)],
    )
    .await;
    end_display(&f, &owner).await;
    store_native(
        &f,
        &owner,
        assistant(REPLY, json!([{"type":"text", "text":"edited"}])),
    )
    .await;
    // The edit left one part but did not change the sparse row recorded for the
    // earlier body, which had two parts.
    f.runner
        .store
        .write(&reference, |tx| {
            tx.tx.execute(
                "UPDATE thalamus_block_order SET orders='[0,2]' WHERE session_ref=?1 AND mid=?2",
                [&reference, REPLY],
            )?;
            Ok(())
        })
        .unwrap();
    let page = f
        .call(
            &owner,
            "session.read",
            json!({"include_display_facts":true}),
        )
        .await
        .unwrap();
    let reply = page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["mid"] == REPLY)
        .unwrap();
    assert_eq!(reply["part_orders"], json!([{"part":"0", "order":0}]));
    assert_eq!(f.runner.block_order_mismatches(), 1);
    assert_eq!(
        f.runner
            .store
            .snapshot(&reference, |tx| tx.block_orders(REPLY))
            .unwrap(),
        Some(vec![0, 2])
    );
}

fn reply_events(f: &stand_in::Fixture, sub: &mut Subscription) -> Vec<Value> {
    events(f, sub)
        .into_iter()
        .filter(|e| e["mid"] == REPLY)
        .collect()
}

fn position(events: &[(&str, Option<u64>)], wanted: (&str, Option<u64>)) -> usize {
    events
        .iter()
        .position(|stamp| *stamp == wanted)
        .unwrap_or_else(|| panic!("{wanted:?} not in {events:?}"))
}

/// Make the stored Claude Code reply the step in flight: its call belongs to the
/// session's active run and has no result yet.
fn hold_claude_call_in_flight(f: &stand_in::Fixture, reference: &str, call: &str) {
    f.runner
        .store
        .write(reference, |tx| {
            let mut run = tx
                .live_runs::<RunRecord>()?
                .pop()
                .expect("the prompt has a run");
            if run.state != "active" {
                run.state = "active".into();
                tx.put_run_state(&run.run_id, &run)?;
            }
            let (_, mut transport) = tx.transport()?;
            assert_eq!(transport[ANTHROPIC_CALLS][call]["mid"], REPLY);
            transport[ANTHROPIC_CALLS][call]["run"] = json!(run.run_id);
            tx.put_transport(&transport)?;
            Ok(())
        })
        .unwrap();
}

#[tokio::test]
async fn block_order_pi_store_before_any_announcement_does_not_invent_identity() {
    let (f, owner) = ready(crate::runner::host::PI).await;
    let reference = owner.session_ref().unwrap();
    let mut follow = ordered(&f, &owner, json!({"block_order":true})).await;
    // Await the journal write before delivering the extension's first display batch.
    store_native(
        &f,
        &owner,
        json!({"id":REPLY, "type":"message", "timestamp":"2026-03-19T13:22:13.025Z",
            "message":{"role":"assistant", "timestamp":1230, "stopReason":"stop", "content":[
                {"type":"thinking", "thinking":"kept"}, {"type":"text", "text":"mislabelled"},
                {"type":"toolCall", "id":"call_1", "name":"echo", "arguments":{}}]}}),
    )
    .await;
    let row = || {
        f.runner
            .store
            .snapshot(&reference, |tx| tx.block_orders(REPLY))
            .unwrap()
    };
    assert_eq!(row(), None, "no orders before the first block announcement");
    assert_eq!(reply_orders(&f, &owner), json!([]));
    assert!(f
        .runner
        .stored_block_snapshot(&reference, REPLY)
        .unwrap()
        .is_empty());
    assert!(reply_events(&f, &mut follow).is_empty());

    ingest(
        &f,
        &owner,
        vec![block_started(
            BlockMessage::LiveId("live-1"),
            0,
            "reasoning",
            None,
        )],
    )
    .await;
    assert_eq!(row(), None, "a partial batch cannot seal");
    ingest(
        &f,
        &owner,
        vec![
            block_started(BlockMessage::LiveId("live-1"), 1, "reasoning", None),
            block_started(
                BlockMessage::LiveId("live-1"),
                2,
                "tool_call",
                Some(("call_1", "echo")),
            ),
            control(json!({"type":"message_started", "mid":REPLY, "live_id":"live-1"})),
        ],
    )
    .await;
    assert_eq!(row(), None, "a link without the display end cannot seal");
    end_display(&f, &owner).await;
    // The unmatched text precedes a matched call and cannot be ordered.
    assert_eq!(row(), Some(vec![]));
    assert_eq!(reply_orders(&f, &owner), json!([]));
    assert_eq!(f.runner.block_order_mismatches(), 1);
}

#[tokio::test]
async fn block_order_late_words_complete_the_same_kind_match_after_storage() {
    let (f, owner) = ready(crate::runner::host::OPENCODE2).await;
    let mut follow = ordered(&f, &owner, json!({"block_order":true})).await;
    let mut plain = f
        .runner
        .subscribe(&owner, &json!({"block_order":false}))
        .await
        .unwrap();
    ingest(
        &f,
        &owner,
        vec![
            block_started(BlockMessage::Mid(REPLY), 0, "text", None),
            text(0, "omitted"),
            block_started(BlockMessage::Mid(REPLY), 1, "text", None),
            text(1, "sur"),
            block_started(
                BlockMessage::Mid(REPLY),
                2,
                "tool_call",
                Some(("call_1", "echo")),
            ),
        ],
    )
    .await;
    events(&f, &mut follow);
    events(&f, &mut plain);
    store_native(
        &f,
        &owner,
        assistant(
            REPLY,
            json!([
                {"type":"text", "text":"survivor"},
                {"type":"tool", "name":"echo", "id":"call_1", "state":{"status":"completed",
                    "input":{}, "content":[{"type":"text", "text":"ok"}]}}
            ]),
        ),
    )
    .await;
    assert_eq!(reply_orders(&f, &owner), json!([]));

    ingest(&f, &owner, vec![text(1, "vivor")]).await;
    assert!(reply_events(&f, &mut follow)
        .iter()
        .any(|frame| frame["type"] == "text_delta" && frame["delta"] == "vivor"));
    assert!(reply_events(&f, &mut plain)
        .iter()
        .all(|frame| frame["type"] != "text_delta"));
    end_display(&f, &owner).await;
    assert_eq!(
        reply_orders(&f, &owner),
        json!([{"part":"0", "order":1}, {"part":"1", "order":2}])
    );
}

#[tokio::test]
async fn block_order_stored_reply_waits_across_restart_and_needs_complete_replay() {
    for (replayed, stopped) in [(true, false), (false, false), (false, true)] {
        let (f, owner) = ready(crate::runner::host::CLAUDE_CODE).await;
        let reference = owner.session_ref().unwrap();
        let _follow = ordered(&f, &owner, json!({"block_order":true})).await;
        let announced = || {
            vec![
                block_started(BlockMessage::Mid(REPLY), 0, "reasoning", None),
                block_started(BlockMessage::Mid(REPLY), 1, "text", None),
            ]
        };
        store_native(
            &f,
            &owner,
            json!({"id":REPLY, "role":"assistant", "content":[
                {"type":"text", "text":"kept"}
            ]}),
        )
        .await;
        ingest(&f, &owner, announced()).await;
        // A new module opens the same store without its old in-memory display cache.
        f.runner.forget_display(&reference);
        assert_eq!(reply_orders(&f, &owner), json!([]));
        assert!(f
            .runner
            .stored_block_snapshot(&reference, REPLY)
            .unwrap()
            .is_empty());
        let row = || {
            f.runner
                .store
                .snapshot(&reference, |tx| tx.block_orders(REPLY))
                .unwrap()
        };
        assert_eq!(row(), None);

        if stopped {
            let _guard = f.runner.lock(&reference).await;
            f.runner
                .abandon_ordered_display(&reference, |_, _| true)
                .unwrap();
        } else {
            if replayed {
                ingest(&f, &owner, announced()).await;
            }
            end_display(&f, &owner).await;
        }
        assert_eq!(row(), Some(if replayed { vec![1] } else { vec![] }));
        assert_eq!(
            reply_orders(&f, &owner),
            if replayed {
                json!([{"part":"0", "order":1}])
            } else {
                json!([])
            }
        );
        assert!(f
            .runner
            .store
            .snapshot(&reference, |tx| Ok(tx.pending_displays()?.is_empty()))
            .unwrap());
        // Replaying the same finish cannot change an abandoned or sealed message.
        end_display(&f, &owner).await;
        assert_eq!(row(), Some(if replayed { vec![1] } else { vec![] }));
    }
}

#[tokio::test]
async fn block_order_terminal_run_waits_for_display_or_the_backstop() {
    let (f, owner) = ready(crate::runner::host::OPENCODE2).await;
    let reference = owner.session_ref().unwrap();
    enable_block_order(&f);
    activate_run(&f, &reference);
    store_native(
        &f,
        &owner,
        assistant(REPLY, json!([{"type":"text","text":"stored"}])),
    )
    .await;
    let ended = f.runner.now();
    f.runner
        .store
        .write(&reference, |tx| {
            let owner = tx
                .live_runs::<RunRecord>()?
                .pop()
                .expect("the active run")
                .run_id;
            let mut run = tx.run_state::<RunRecord>(&owner)?.unwrap();
            run.state = "completed".into();
            run.ended_at = Some(ended);
            tx.put_run_state(&owner, &run)?;
            Ok(())
        })
        .unwrap();
    // A harness switch may leave this copy frozen past the display deadline.
    // It must not stay on the active sweep list trying a forbidden write.
    let freeze = f
        .runner
        .store
        .cuts
        .gate
        .reserve("moving", &[&reference])
        .unwrap_or_else(|_| panic!("the finished chat must be free to move"));
    f.clock
        .fetch_add(60_000, std::sync::atomic::Ordering::SeqCst);
    for _ in 0..3 {
        f.runner.sweep().await;
    }
    {
        let sets = f.runner.sweep_sets.lock().unwrap();
        assert!(sets.visits.contains_key(&reference));
        assert!(!sets.active.contains(&reference));
    }
    assert_eq!(f.runner.block_order_display_end_timeouts(), 0);
    drop(freeze);
    let _guard = f.runner.lock(&reference).await;
    assert_eq!(
        f.runner
            .expire_ordered_display(&reference, ended + 59_999)
            .unwrap(),
        Some(ended + 60_000)
    );
    assert_eq!(reply_orders(&f, &owner), json!([]));
    assert_eq!(f.runner.block_order_display_end_timeouts(), 0);
    assert_eq!(
        f.runner
            .expire_ordered_display(&reference, ended + 60_000)
            .unwrap(),
        None
    );
    assert_eq!(f.runner.block_order_display_end_timeouts(), 1);
    assert_eq!(reply_orders(&f, &owner), json!([]));
    assert_eq!(
        f.runner
            .store
            .snapshot(&reference, |tx| tx.block_orders(REPLY))
            .unwrap(),
        Some(vec![])
    );
}

#[tokio::test]
async fn block_order_pi_store_first_without_a_unique_match_waits_for_the_link() {
    let (f, owner) = ready(crate::runner::host::PI).await;
    let reference = owner.session_ref().unwrap();
    let mut named = ordered(&f, &owner, json!({"block_order":true})).await;
    ingest(&f, &owner, vec![
        block_started(BlockMessage::LiveId("live-1"), 0, "reasoning", None),
        block_started(BlockMessage::LiveId("live-1"), 1, "text", None),
        json!({"kind":"display", "event":{"type":"text_delta", "live_id":"live-1", "part":"1", "delta":"written"}}),
    ]).await;
    // The second stored text was never announced live, so the live reply doesn't
    // account for every stored part: its orders are left until the ids are linked.
    store_native(
        &f,
        &owner,
        json!({"id":REPLY, "type":"message",
        "timestamp":"2026-03-19T13:22:13.025Z", "message":{"role":"assistant",
        "timestamp":1230, "stopReason":"stop", "content":[
            {"type":"text", "text":"written"}, {"type":"text", "text":"unseen"}]}}),
    )
    .await;
    assert_eq!(
        f.runner
            .store
            .snapshot(&reference, |tx| tx.block_orders(REPLY))
            .unwrap(),
        None
    );
    assert_eq!(reply_orders(&f, &owner), json!([]));
    assert!(events(&f, &mut named).iter().all(|e| e["mid"] != REPLY));

    ingest(
        &f,
        &owner,
        vec![control(
            json!({"type":"message_started", "mid":REPLY, "live_id":"live-1"}),
        )],
    )
    .await;
    assert_eq!(reply_orders(&f, &owner), json!([]));
    end_display(&f, &owner).await;
    // At display end the text keeps its announced order and the unseen text goes above every
    // announced block, once.
    assert_eq!(
        f.runner
            .store
            .snapshot(&reference, |tx| tx.block_orders(REPLY))
            .unwrap(),
        Some(vec![1, 2])
    );
    assert_eq!(
        reply_orders(&f, &owner),
        json!([{"part":"0", "order":1}, {"part":"1", "order":2}])
    );
    assert_eq!(f.runner.block_order_mismatches(), 1);
}

#[tokio::test]
async fn block_order_an_unseen_call_after_a_hole_is_announced_above_the_live_blocks() {
    let (f, owner) = ready(crate::runner::host::OPENCODE2).await;
    let reference = owner.session_ref().unwrap();
    let mut follow = ordered(&f, &owner, json!({"block_order":true})).await;
    ingest(&f, &owner, vec![
        control(json!({"type":"message_started", "mid":REPLY})),
        block_started(BlockMessage::Mid(REPLY), 0, "text", None),
        block_started(BlockMessage::Mid(REPLY), 1, "text", None),
        text(1, "kept"),
        control(json!({"type":"tool_started", "mid":REPLY, "tool_call_id":"call_1", "name":"echo", "arguments":{}})),
    ]).await;
    let live = stamps(&reply_events(&f, &mut follow))
        .into_iter()
        .map(|(kind, order)| (kind.to_owned(), order))
        .collect::<Vec<_>>();
    assert!(
        live.iter().all(|(kind, _)| kind != "tool_started"),
        "{live:?}"
    );
    end_display(&f, &owner).await;
    f.host.push(assistant(
        REPLY,
        json!([
            {"type":"text", "text":"kept"},
            {"type":"tool", "name":"echo", "id":"call_1", "state":{"status":"completed",
                "input":{}, "content":[{"type":"text", "text":"ok"}]}}
        ]),
    ));
    f.observe(&reference).await;
    assert_eq!(
        f.runner
            .store
            .snapshot(&reference, |tx| tx.block_orders(REPLY))
            .unwrap(),
        Some(vec![1, 2])
    );
    assert_eq!(f.runner.block_order_mismatches(), 1);
    let stored = reply_events(&f, &mut follow);
    let stored = stamps(&stored);
    assert!(!stored.contains(&("block_started", Some(1))), "{stored:?}");
    assert!(
        position(&stored, ("block_started", Some(2)))
            < position(&stored, ("tool_started", Some(2))),
        "{stored:?}"
    );
}

#[tokio::test]
async fn block_order_historical_rows_are_not_sealed_or_announced() {
    let (f, owner) = ready(crate::runner::host::OPENCODE2).await;
    let reference = owner.session_ref().unwrap();
    let mut follow = ordered(&f, &owner, json!({"block_order":true})).await;
    let body = assistant(REPLY, json!([{"type":"text", "text":"moved"}]));
    let lineage = f.runner.session(&reference).unwrap().unwrap().lineage;
    f.host.push(body.clone());
    let mut batch: crate::bridge::shim_v4::Batch =
        serde_json::from_value(json!({"lineage":lineage, "steps":[], "messages":[
            {"mid":REPLY, "digest":store::transcript::digest(&body), "message":body, "tags":[]}
        ]}))
        .unwrap();
    batch.historical = true;
    let ack = f
        .runner
        .batch_read_at(&reference, batch, f.runner.dispatch_mark())
        .await
        .unwrap();
    assert!(
        ack.assigned.iter().any(|entry| entry.mid == REPLY),
        "{ack:?}"
    );
    assert_eq!(
        f.runner
            .store
            .snapshot(&reference, |tx| tx.block_orders(REPLY))
            .unwrap(),
        None
    );
    assert!(events(&f, &mut follow)
        .iter()
        .all(|e| e["type"] != "block_started"));
    assert_eq!(reply_orders(&f, &owner), json!([]));
}

async fn idle_opencode() -> (stand_in::Fixture, Binding) {
    let (f, owner) = ready(crate::runner::host::OPENCODE2).await;
    set_block_order(&f, false);
    f.host.answer(&f.host.only(), "the previous turn is done");
    let reference = owner.session_ref().unwrap();
    f.observe(&reference).await;
    assert!(f
        .runner
        .store
        .snapshot(&reference, |tx| Ok(tx.live_runs::<RunRecord>()?.is_empty()))
        .unwrap());
    (f, owner)
}

async fn ingest_server_history(
    f: &stand_in::Fixture,
    reference: &str,
    range: std::ops::Range<usize>,
) {
    let lineage = f.runner.session(reference).unwrap().unwrap().lineage;
    let messages: Vec<_> = range
        .map(|index| {
            let mid = format!("history-{index:06}");
            let body = assistant(&mid, json!([{"type":"text", "text":"stored answer"}]));
            f.host.push(body.clone());
            json!({"mid":mid, "digest":store::transcript::digest(&body), "message":body, "tags":[]})
        })
        .collect();
    // The server publishes message starts and finishes even for old rows. Unlike
    // moved-file intake it doesn't mark the batch `historical`.
    let batch = serde_json::from_value(json!({"lineage":lineage, "steps":[], "messages":messages}))
        .unwrap();
    let ack = f
        .runner
        .batch_read_at(reference, batch, f.runner.dispatch_mark())
        .await
        .unwrap();
    assert_eq!(ack.assigned.len(), messages.len());
}

#[tokio::test]
async fn block_order_server_history_does_not_accumulate_pending_display() {
    let (f, owner) = idle_opencode().await;
    let reference = owner.session_ref().unwrap();
    let mut follow = ordered(&f, &owner, json!({"block_order":true})).await;
    for batch in 0..3 {
        let start = batch * 4;
        ingest_server_history(&f, &reference, start..start + 4).await;
        let pending = f
            .runner
            .store
            .snapshot(&reference, |tx| tx.pending_displays())
            .unwrap();
        assert_eq!(
            pending.len(),
            0,
            "stored history cannot gain a live display"
        );
        assert!(f.runner.live_events.lock().unwrap()[&reference]
            .ordered
            .pending
            .is_empty());
        let events = events(&f, &mut follow);
        for index in start..start + 4 {
            let mid = format!("history-{index:06}");
            assert!(events
                .iter()
                .any(|e| e["mid"] == mid && e["type"] == "message_finished"));
            assert!(!events
                .iter()
                .any(|e| e["mid"] == mid && e["type"] == "block_started"));
            assert_eq!(
                f.runner
                    .store
                    .snapshot(&reference, |tx| tx.block_orders(&mid))
                    .unwrap(),
                None
            );
        }
    }
}

/// While a run is active, a stored reply no reader was shown waits for its display's end.
/// The replies of a history taken in for the first time don't, except the newest of each
/// batch: they are recorded as having no orders, as they would be a minute after their run
/// ended, when the runner gives up waiting for their displays.
#[tokio::test]
async fn block_order_a_first_history_intake_keeps_no_display_of_a_reply_another_follows() {
    let (f, owner) = ready(crate::runner::host::OPENCODE2).await;
    let reference = owner.session_ref().unwrap();
    let displays = || {
        f.runner
            .store
            .snapshot(&reference, |tx| tx.pending_displays())
            .unwrap()
            .into_keys()
            .collect::<Vec<_>>()
    };
    let orders = |index: usize| {
        let mid = format!("history-{index:06}");
        f.runner
            .store
            .snapshot(&reference, |tx| tx.block_orders(&mid))
            .unwrap()
    };
    assert!(f.runner.begin_intake(&reference));
    for batch in 0..3 {
        ingest_server_history(&f, &reference, batch * 4..batch * 4 + 4).await;
    }
    assert_eq!(
        displays(),
        ["history-000003", "history-000007", "history-000011"]
    );
    assert_eq!((orders(2), orders(3)), (Some(vec![]), None));
    f.runner.end_intake(&reference).await;
    ingest_server_history(&f, &reference, 12..16).await;
    assert_eq!(displays().len(), 7, "an ordinary intake waits as before");
    // Giving up the wait leaves the same row for a reply that waited.
    f.runner
        .abandon_ordered_display(&reference, |_, _| true)
        .unwrap();
    assert_eq!(displays(), Vec::<String>::new());
    assert_eq!((orders(3), orders(14)), (Some(vec![]), Some(vec![])));
}

/// A reply that readers were shown while it was written keeps the order they saw, also when
/// a first history intake stores it with more rows to follow, and whether its display ends
/// before or after that.
#[tokio::test]
async fn block_order_a_first_history_intake_keeps_the_order_a_reply_was_shown_in() {
    use crate::runner::window_ingest::{PartOfRead, ReadSoFar, Then};
    for ends_first in [true, false] {
        let (f, owner) = ready(crate::runner::host::OPENCODE2).await;
        let reference = owner.session_ref().unwrap();
        let mut follow = ordered(&f, &owner, json!({"block_order":true})).await;
        let start = |order, kind, call| block_started(BlockMessage::Mid(REPLY), order, kind, call);
        ingest(
            &f,
            &owner,
            vec![
                control(json!({"type":"message_started", "mid":REPLY})),
                start(0, "text", None),
                // The stored reply leaves this block out, so its parts' places alone
                // don't say in which order they were shown.
                start(1, "reasoning", None),
                start(2, "tool_call", Some(("call_1", "read"))),
            ],
        )
        .await;
        let shown: Vec<_> = events(&f, &mut follow)
            .iter()
            .filter(|event| event["type"] == "block_started")
            .map(|event| event["order"].as_u64().unwrap())
            .collect();
        assert_eq!(shown, [0, 1, 2]);
        if ends_first {
            end_display(&f, &owner).await;
        }

        assert!(f.runner.begin_intake(&reference));
        let body = assistant(
            REPLY,
            json!([
                {"type":"text", "text":"hello"},
                {"type":"tool", "id":"call_1", "name":"read",
                    "time":{"created":1231,"ran":1234,"completed":1239},
                    "state":{"status":"completed", "input":{},
                        "content":[{"type":"text", "text":"ok"}]}}
            ]),
        );
        f.host.push(body.clone());
        let lineage = f.runner.session(&reference).unwrap().unwrap().lineage;
        let batch = serde_json::from_value(json!({"lineage":lineage, "steps":[], "messages":[
            {"mid":REPLY, "digest":store::transcript::digest(&body), "message":body, "tags":[]}
        ]}))
        .unwrap();
        let more_follows = PartOfRead {
            order: None,
            so_far: &ReadSoFar::default(),
            then: Then::MoreOfTheTurn,
        };
        f.runner
            .batch_of_read(&reference, batch, f.runner.dispatch_mark(), more_follows)
            .await
            .unwrap();
        if !ends_first {
            end_display(&f, &owner).await;
        }
        assert_eq!(
            f.runner
                .store
                .snapshot(&reference, |tx| tx.block_orders(REPLY))
                .unwrap(),
            Some(vec![0, 2]),
            "display ended before the intake: {ends_first}"
        );
        assert_eq!(f.runner.block_order_mismatches(), 0);
    }
}

/// The transport state holds an entry for each reply whose display hasn't ended, so a
/// batch that decoded it for each of its messages would take time in the square of them.
#[tokio::test]
async fn block_order_a_batch_decodes_the_display_state_as_often_however_long_it_is() {
    let (f, owner) = ready(crate::runner::host::OPENCODE2).await;
    let reference = owner.session_ref().unwrap();
    ingest_server_history(&f, &reference, 0..5).await;
    let mut decodes = Vec::new();
    for range in [5..10, 10..50] {
        crate::runner::tests_sweep_cost::PROFILE
            .with_borrow_mut(|profile| *profile = Some(Default::default()));
        ingest_server_history(&f, &reference, range).await;
        let profile = crate::runner::tests_sweep_cost::PROFILE.take().unwrap();
        decodes.push(profile.decode_calls("window transport"));
    }
    assert!(decodes[0] > 0);
    assert_eq!(decodes[0], decodes[1]);
}

#[tokio::test]
async fn block_order_a_stale_row_is_resolved_the_same_way_everywhere() {
    use crate::runner::block_order::stored;
    let (f, owner) = ready(crate::runner::host::CLAUDE_CODE).await;
    let reference = owner.session_ref().unwrap();
    enable_block_order(&f);
    for (order, kind, call) in [
        (0, "reasoning", None),
        (1, "text", None),
        (2, "tool_call", Some(("call_1", "read"))),
    ] {
        ingest(
            &f,
            &owner,
            vec![block_started(BlockMessage::Mid(REPLY), order, kind, call)],
        )
        .await;
    }
    let call = json!({"type":"tool_use", "name":"read", "id":"call_1", "input":{}});
    end_display(&f, &owner).await;
    store_native(
        &f,
        &owner,
        json!({"id":REPLY, "role":"assistant", "content":[call.clone()]}),
    )
    .await;
    // An older build rewrote [text, call] to [call] and left the row it doesn't know.
    let profile = crate::compaction::ANTHROPIC_SERIALIZER_PROFILE;
    let before = stored(
        profile,
        &json!({"role":"assistant", "content":[{"type":"text", "text":"kept"}, call]}),
    )
    .unwrap();
    f.runner
        .store
        .write(&reference, |tx| {
            tx.seal_block_orders(REPLY, &[1, 2], &before)
        })
        .unwrap();

    assert_eq!(reply_orders(&f, &owner), json!([{"part":"0", "order":2}]));
    hold_claude_call_in_flight(&f, &reference, "call_1");
    let mut attach = ordered(&f, &owner, json!({"from":"live", "block_order":true})).await;
    let snapshot = reply_events(&f, &mut attach);
    let snapshot = stamps(&snapshot);
    assert!(
        snapshot.contains(&("tool_started", Some(2))),
        "{snapshot:?}"
    );
    assert!(
        snapshot.contains(&("block_started", Some(2))),
        "{snapshot:?}"
    );
    assert!(
        !snapshot.contains(&("block_started", Some(1))),
        "{snapshot:?}"
    );
}

#[tokio::test]
async fn block_order_a_reset_sees_a_new_response_started_in_the_same_batch() {
    let (f, owner) = ready(crate::runner::host::CLAUDE_CODE).await;
    let reference = owner.session_ref().unwrap();
    enable_block_order(&f);
    ingest(
        &f,
        &owner,
        vec![block_started(
            BlockMessage::Mid(REPLY),
            0,
            "tool_call",
            Some(("call_1", "read")),
        )],
    )
    .await;
    end_display(&f, &owner).await;
    store_native(
        &f,
        &owner,
        json!({"id":REPLY, "role":"assistant", "content":[
            {"type":"tool_use", "name":"read", "id":"call_1", "input":{}}
        ]}),
    )
    .await;
    hold_claude_call_in_flight(&f, &reference, "call_1");
    let mut follow = ordered(&f, &owner, json!({"from":"live", "block_order":true})).await;
    events(&f, &mut follow);
    ingest(
        &f,
        &owner,
        vec![
            block_started(BlockMessage::Mid("another"), 0, "text", None),
            json!({"kind":"display", "event":{"type":"text_delta", "mid":"another", "part":"0", "delta":"withdrawn"}}),
            json!({"kind":"display", "event":{"type":"display_reset"}}),
        ],
    )
    .await;
    let rebuilt = events(&f, &mut follow);
    assert_eq!(
        stamps(&rebuilt),
        vec![
            ("block_started", Some(0)),
            ("text_delta", Some(0)),
            ("display_reset", None),
        ]
    );
    assert_eq!(rebuilt[0]["mid"], "another");
}

#[tokio::test]
async fn block_order_a_lagged_reader_gets_a_gap_and_no_starts_from_the_middle() {
    let (f, owner) = ready(crate::runner::host::OPENCODE2).await;
    let mut follow = ordered(&f, &owner, json!({"block_order":true})).await;
    ingest(
        &f,
        &owner,
        (0..300)
            .map(|pos| block_started(BlockMessage::Mid(REPLY), pos, "text", None))
            .collect(),
    )
    .await;
    let lagged = events(&f, &mut follow);
    assert_eq!(stamps(&lagged), vec![("display_gap", None)]);
    assert!(
        f.runner.poll(&mut follow).is_err(),
        "the reader must reattach"
    );
}

#[tokio::test]
async fn block_order_a_run_end_withdraws_an_unstored_ordered_reply() {
    let (f, owner) = ready(crate::runner::host::PI).await;
    let reference = owner.session_ref().unwrap();
    let mut follow = ordered(&f, &owner, json!({"block_order":true})).await;
    ingest(
        &f,
        &owner,
        vec![
            control(json!({"type":"message_started", "mid":REPLY})),
            block_started(BlockMessage::Mid(REPLY), 0, "text", None),
            text(0, "draft"),
            control(json!({"type":"message_finished", "mid":REPLY})),
        ],
    )
    .await;
    events(&f, &mut follow);
    // Pi never stores the reply; the run ends and releases its held lifecycle.
    f.runner
        .store
        .write(&reference, |tx| {
            let mut run = tx
                .live_runs::<RunRecord>()?
                .pop()
                .expect("the prompt has a run");
            run.state = "completed".into();
            tx.put_run_state(&run.run_id, &run)?;
            tx.event(json!({"event":"run_ended", "run_id":run.run_id, "state":"completed"}));
            Ok(())
        })
        .unwrap();
    let ended = events(&f, &mut follow);
    let ended = stamps(&ended);
    assert!(ended.contains(&("run_finished", None)), "{ended:?}");
    assert!(
        position(&ended, ("display_reset", None)) < position(&ended, ("message_finished", None)),
        "{ended:?}"
    );
    let states = f.runner.live_events.lock().unwrap();
    assert!(!states[&reference].ordered.waiting_for_storage(REPLY));
}

#[tokio::test]
async fn block_order_a_tool_start_without_an_order_waits_for_the_seal() {
    let (f, owner) = ready(crate::runner::host::OPENCODE2).await;
    let reference = owner.session_ref().unwrap();
    enable_block_order(&f);
    ingest(&f, &owner, vec![
        control(json!({"type":"message_started", "mid":REPLY})),
        control(json!({"type":"tool_started", "mid":REPLY, "tool_call_id":"call_1", "name":"read", "arguments":{}})),
    ]).await;
    activate_run(&f, &reference);
    // A restart lost the in-memory display state of the unstored reply.
    f.runner.forget_display(&reference);
    let mut replay = ordered(&f, &owner, json!({"from":"live", "block_order":true})).await;
    let early = events(&f, &mut replay);
    assert!(
        early.iter().all(|e| e["type"] != "tool_started"),
        "{early:?}"
    );
    f.host.push(assistant(
        REPLY,
        json!([{"type":"tool", "name":"read", "id":"call_1", "state":{"status":"completed",
            "input":{}, "content":[{"type":"text", "text":"ok"}]}}]),
    ));
    f.observe(&reference).await;
    assert!(events(&f, &mut replay)
        .iter()
        .all(|e| e["type"] != "tool_started"));
    ingest(
        &f,
        &owner,
        vec![block_started(
            BlockMessage::Mid(REPLY),
            0,
            "tool_call",
            Some(("call_1", "read")),
        )],
    )
    .await;
    end_display(&f, &owner).await;
    let sealed = events(&f, &mut replay);
    let sealed = stamps(&sealed);
    // The step's replayed controls may precede the snapshot, but the call now carries
    // the order of its stored block, which the seal announced.
    assert!(sealed.contains(&("tool_started", Some(0))), "{sealed:?}");
    assert!(sealed.contains(&("block_started", Some(0))), "{sealed:?}");
}

fn activate_run(f: &stand_in::Fixture, reference: &str) {
    f.runner
        .store
        .write(reference, |tx| {
            let mut run = tx
                .live_runs::<RunRecord>()?
                .pop()
                .expect("the prompt has a run");
            run.state = "active".into();
            tx.put_run_state(&run.run_id, &run)?;
            Ok(())
        })
        .unwrap();
}

#[tokio::test]
async fn block_order_restart_sees_an_unstored_claude_code_reply() {
    let (f, owner) = ready(crate::runner::host::CLAUDE_CODE).await;
    let reference = owner.session_ref().unwrap();
    enable_block_order(&f);
    activate_run(&f, &reference);
    ingest(
        &f,
        &owner,
        vec![
            block_started(BlockMessage::Mid("m_live"), 0, "text", None),
            json!({"kind":"display", "event":{"type":"text_delta", "mid":"m_live", "part":"0", "delta":"words"}}),
        ],
    )
    .await;
    assert!(restart_display_gaps(&f.runner.store)
        .unwrap()
        .contains_key(&reference));
}

#[tokio::test]
async fn block_order_attach_snapshot_comes_before_later_controls() {
    let (f, owner) = ready(crate::runner::host::OPENCODE2).await;
    let reference = owner.session_ref().unwrap();
    enable_block_order(&f);
    ingest(
        &f,
        &owner,
        vec![
            block_started(BlockMessage::Mid(REPLY), 0, "text", None),
            text(0, "streaming"),
        ],
    )
    .await;
    let mut attach = ordered(&f, &owner, json!({"from":"live", "block_order":true})).await;
    // Committed after the attach, but with a production order older than it (a start
    // held back and released later keeps its first order).
    f.runner
        .store
        .write(&reference, |tx| {
            tx.event(json!({"event":{"type":"message_started", "mid":"m_later"}, "_order": 1}));
            Ok(())
        })
        .unwrap();
    let frames = events(&f, &mut attach);
    let frames = stamps(&frames);
    assert_eq!(frames[0], ("display_reset", None), "{frames:?}");
    assert!(
        position(&frames, ("text_delta", Some(0))) < position(&frames, ("message_started", None)),
        "{frames:?}"
    );
}

/// What `run` logs about words held back from ordered readers, one line per reply.
async fn held_lines(run: impl std::future::Future<Output = ()>) -> Vec<String> {
    #[derive(Clone, Default)]
    struct Logs(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for Logs {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let logs = Logs::default();
    let capture = logs.clone();
    crate::tests::no_log_line_is_lost();
    let guard = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_writer(move || capture.clone())
            .finish(),
    );
    run.await;
    drop(guard);
    let out = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
    out.lines()
        .filter(|line| line.contains("held back from ordered readers"))
        .map(str::to_owned)
        .collect()
}

fn longest_ms(line: &str) -> u64 {
    let (_, rest) = line.split_once("longest_ms=").expect("the longest hold");
    rest.split(' ').next().unwrap().parse().unwrap()
}

/// Words that arrive before an earlier block's start are held on the ordered lane. A hold
/// of more than half a second is logged once, when the reply ends, with what the words
/// waited for and none of the words.
#[tokio::test]
async fn block_order_logs_a_long_hold_once_when_the_reply_ends() {
    let start = |position, kind| block_started(BlockMessage::Mid(REPLY), position, kind, None);
    let stored = |f: &stand_in::Fixture| {
        f.host.push(json!({"id":REPLY, "type":"assistant",
            "time":{"created":1230,"completed":1240}, "finish":"stop", "content":[
                {"type":"reasoning", "text":"thought"}, {"type":"text", "text":"SECRET WORDS"}]}));
    };
    for (hold_ms, starts_late) in [(600, true), (600, false), (0, true)] {
        let (f, owner) = ready(crate::runner::host::OPENCODE2).await;
        let reference = owner.session_ref().unwrap();
        let mut follow = ordered(&f, &owner, json!({"block_order":true})).await;
        let lines = held_lines(async {
            ingest(&f, &owner, vec![start(1, "text"), text(1, "SECRET ")]).await;
            tokio::time::sleep(std::time::Duration::from_millis(hold_ms)).await;
            ingest(&f, &owner, vec![text(1, "WORDS")]).await;
            assert!(events(&f, &mut follow).is_empty());
            if starts_late {
                ingest(&f, &owner, vec![start(0, "reasoning")]).await;
                assert_eq!(events(&f, &mut follow)[2]["delta"], "SECRET WORDS");
            }
            stored(&f);
            end_display(&f, &owner).await;
            f.observe(&reference).await;
            // The same display end again finds the reply already logged.
            end_display(&f, &owner).await;
        })
        .await;
        if hold_ms == 0 {
            assert!(lines.is_empty(), "{lines:?}");
            continue;
        }
        let [line] = lines.as_slice() else {
            panic!("expected one line: {lines:?}");
        };
        assert!((500..10_000).contains(&longest_ms(line)), "{line}");
        let ended_by = if starts_late {
            "ended_by=BlockStart"
        } else {
            "ended_by=StoredReply"
        };
        let session = format!("session=\"{reference}\"");
        for part in [
            " INFO ",
            "mid=\"m_reply\"",
            "pieces=2",
            "waited_for=the start of block 0",
            ended_by,
            &session,
        ] {
            assert!(line.contains(part), "{part} in {line}");
        }
        assert!(!line.contains("SECRET"), "{line}");
    }
}

/// A reply that is taken off the display while its words are still held logs that too:
/// those readers never got the words live at all.
#[tokio::test]
async fn block_order_logs_a_long_hold_of_a_withdrawn_reply() {
    let (f, owner) = ready(crate::runner::host::CLAUDE_CODE).await;
    let _follow = ordered(&f, &owner, json!({"block_order":true})).await;
    let lines = held_lines(async {
        ingest(&f, &owner, vec![text(1, "draft")]).await;
        tokio::time::sleep(std::time::Duration::from_millis(600)).await;
        let reset = json!({"kind":"display", "event":{"type":"display_reset"}});
        ingest(&f, &owner, vec![reset.clone()]).await;
        ingest(&f, &owner, vec![reset]).await;
    })
    .await;
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(lines[0].contains("pieces=1"), "{lines:?}");
    assert!(lines[0].contains("ended_by=Withdrawn"), "{lines:?}");
}

/// A session of Antigravity, whose thinking stands beside the stored reply and streams under a
/// part that is no position, with its run going on.
async fn antigravity() -> (stand_in::Fixture, Binding) {
    let harness = crate::runner::host::ANTIGRAVITY;
    let f = stand_in::fixture_for(harness);
    let mut owner = stand_in::owner();
    owner.identity = subc_protocol::BindIdentity::new(harness, "s1");
    let send = json!({"prompt":"hello", "send_id":"block-test",
        "model":{"provider":"google","model":"sample-model"}});
    let sent = f.call(&owner, "session.send", send).await.unwrap();
    let reference = owner.session_ref().unwrap();
    f.handover_finished(&reference).await;
    f.runner
        .store
        .write(&reference, |tx| {
            let run = sent["run_id"].as_str().unwrap();
            let mut record = tx.run_state::<RunRecord>(run)?.unwrap();
            record.state = "active".into();
            tx.put_run_state(run, &record)?;
            tx.event(record.started_event());
            Ok(())
        })
        .unwrap();
    (f, owner)
}

fn started(position: u32, kind: &str, part: &str) -> Value {
    let start = block_started(BlockMessage::Mid(REPLY), position, kind, None);
    crate::bridge::shim_v4::with_delta_part(start, part)
}

fn piece(kind: &str, part: &str, delta: &str) -> Value {
    json!({"kind":"display", "event":{"type":kind, "mid":REPLY, "part":part, "delta":delta}})
}

/// The deltas keep the names of the parts they belong to, and carry the places of their blocks.
/// The stored reply has no part for its thinking, so that place stays empty, and a reader that
/// didn't ask for the order gets the same frames as ever.
#[tokio::test]
async fn block_order_places_a_part_that_is_named_by_no_position() {
    let (f, owner) = antigravity().await;
    enable_block_order(&f);
    let head = f
        .runner
        .store
        .last_cursor(&owner.session_ref().unwrap())
        .unwrap()
        .unwrap()
        .to_head();
    let mut plain = f
        .runner
        .subscribe(&owner, &json!({"from": head}))
        .await
        .unwrap();
    let mut opted = ordered(&f, &owner, json!({"from": head, "block_order": true})).await;
    let call = block_started(
        BlockMessage::Mid(REPLY),
        2,
        "tool_call",
        Some(("c1", "echo")),
    );
    ingest(
        &f,
        &owner,
        vec![
            started(0, "reasoning", "thought"),
            piece("reasoning_delta", "thought", "Hm. "),
            started(1, "text", "0"),
            piece("text_delta", "0", "I will "),
            piece("reasoning_delta", "thought", "Yes."),
            piece("text_delta", "0", "echo."),
        ],
    )
    .await;
    let live = events(&f, &mut opted);
    let seen: Vec<_> = live
        .iter()
        .map(|event| {
            let part = event["part"].as_str().unwrap_or("-");
            (
                event["type"].as_str().unwrap(),
                part,
                event["order"].as_u64(),
            )
        })
        .collect();
    assert_eq!(
        seen,
        [
            ("block_started", "-", Some(0)),
            ("reasoning_delta", "thought", Some(0)),
            ("block_started", "-", Some(1)),
            ("text_delta", "0", Some(1)),
            ("reasoning_delta", "thought", Some(0)),
            ("text_delta", "0", Some(1)),
        ]
    );
    assert!(!json!(live).to_string().contains("delta_part"));
    let mut late = ordered(&f, &owner, json!({"block_order": true})).await;
    let snapshot = events(&f, &mut late);
    let whole: Vec<_> = snapshot
        .iter()
        .filter_map(|event| Some((event["delta"].as_str()?, event["order"].as_u64())))
        .collect();
    assert_eq!(whole, [("Hm. Yes.", Some(0)), ("I will echo.", Some(1))]);

    ingest(
        &f,
        &owner,
        vec![call, crate::bridge::shim_v4::display_ended(REPLY)],
    )
    .await;
    store_native(
        &f,
        &owner,
        json!({"id":REPLY, "kind":"model", "role":"model", "status":3, "createdAt":1,
            "finishedAt":2, "stepDigest":"d", "parts":[{"text":"I will echo."},
            {"functionCall":{"id":"c1", "name":"mcp_thalamus_echo", "args":{}}}]}),
    )
    .await;
    let reference = owner.session_ref().unwrap();
    let orders = f.runner.store.read(&reference, |tx| tx.block_orders(REPLY));
    assert_eq!(orders.unwrap(), Some(vec![1, 2]));
    assert_eq!(f.runner.block_order_mismatches(), 0);
    // The row was stored for no run, and only a run's replies are announced as finished. The
    // tests with the real agent check that end.
    let rest = reply_events(&f, &mut opted);
    assert_eq!(stamps(&rest), [("block_started", Some(2))]);

    let frames = f.runner.poll(&mut plain).unwrap();
    let displays: Vec<_> = frames
        .iter()
        .filter(|frame| frame["kind"] == "display")
        .collect();
    assert_eq!(displays.len(), 4, "{displays:?}");
    for frame in displays {
        assert!(frame["event"].get("order").is_none(), "{frame}");
        assert_ne!(frame["event"]["type"], "block_started");
    }
}

/// The host threw a reply away. Its blocks are withdrawn once, and the next reply can stand
/// under the same id with other blocks.
#[tokio::test]
async fn block_order_a_thrown_away_reply_frees_its_id() {
    let (f, owner) = antigravity().await;
    let mut opted = ordered(&f, &owner, json!({"block_order": true})).await;
    events(&f, &mut opted);
    let reset = json!({"kind":"display", "event":{"type":"display_reset"}});
    ingest(
        &f,
        &owner,
        vec![
            started(0, "reasoning", "thought"),
            piece("reasoning_delta", "thought", "Hm."),
            reset,
        ],
    )
    .await;
    let reference = owner.session_ref().unwrap();
    let thrown_away = [REPLY.to_owned()];
    f.runner
        .forget_unstored_blocks(&reference, Some(&thrown_away))
        .await
        .unwrap();
    let pending = f.runner.store.read(&reference, |tx| tx.pending_displays());
    assert!(pending.unwrap().is_empty());
    let next = vec![started(0, "text", "0"), piece("text_delta", "0", "Hi.")];
    ingest(&f, &owner, next).await;
    let seen = events(&f, &mut opted);
    assert_eq!(
        stamps(&seen),
        [
            ("block_started", Some(0)),
            ("reasoning_delta", Some(0)),
            ("display_reset", None),
            ("block_started", Some(0)),
            ("text_delta", Some(0)),
        ]
    );
    assert_eq!(seen[3]["kind"], "text");
}

/// A restart cuts a reply that is being streamed. Its blocks are withdrawn before the cut is
/// recorded, and every reader is still told, once, to drop its words before it hears that the
/// run waits: also one that didn't ask for the order of blocks.
#[tokio::test]
async fn block_order_a_cut_reply_is_taken_back_from_every_reader() {
    let (f, owner) = antigravity().await;
    f.runner.set_resume_after_restart(true);
    let mut opted = ordered(&f, &owner, json!({"block_order": true})).await;
    let mut plain = ordered(&f, &owner, json!({})).await;
    let words = vec![started(0, "text", "0"), piece("text_delta", "0", "Half")];
    ingest(&f, &owner, words).await;
    for reader in [&mut opted, &mut plain] {
        let seen = events(&f, reader);
        assert!(seen.iter().any(|event| event["type"] == "text_delta"));
    }
    f.runner
        .seal_session_restart(&owner.session_ref().unwrap(), "host_exited")
        .await
        .unwrap();
    for (reader, name) in [(&mut opted, "ordered"), (&mut plain, "plain")] {
        let seen = events(&f, reader);
        let types: Vec<_> = seen.iter().map(|event| &event["type"]).collect();
        assert_eq!(types, ["display_reset", "run_status"], "{name}: {seen:?}");
        assert_eq!(seen[1]["awaits"]["reason"], "restart", "{name}");
    }
}

/// The reply a restart cut is left out of the chat by its id, also when its blocks were
/// withdrawn first. Claude Code's host leaves out nothing of it by itself.
#[tokio::test]
async fn block_order_a_cut_reply_goes_on_the_list_of_left_out_messages() {
    use crate::runner::host::{CLAUDE_CODE, OPENCODE2, PI};
    for harness in [CLAUDE_CODE, OPENCODE2, PI] {
        for block_order in [false, true] {
            let (f, owner) = ready(harness).await;
            let reference = owner.session_ref().unwrap();
            f.runner.set_resume_after_restart(true);
            set_block_order(&f, block_order);
            activate_run(&f, &reference);
            let words = vec![
                block_started(BlockMessage::Mid(REPLY), 0, "text", None),
                text(0, "Half"),
            ];
            ingest(&f, &owner, words).await;
            f.runner
                .seal_session_restart(&reference, "host_exited")
                .await
                .unwrap();
            let left_out = f.runner.excluded_host_messages(&reference).unwrap();
            assert!(
                left_out.contains(REPLY),
                "{harness}, block order {block_order}: {left_out:?}"
            );
        }
    }
}
