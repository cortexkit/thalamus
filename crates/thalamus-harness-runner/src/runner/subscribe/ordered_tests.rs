use super::*;
use crate::bridge::shim_v4::{block_started, BlockMessage, EventBatch};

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
    f.runner
        .block_order_for_test
        .store(true, std::sync::atomic::Ordering::Relaxed);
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
    assert!(!super::super::declared_host_groups(owner.harness()).contains(&groups::BLOCK_ORDER));
    assert!(
        super::super::declared_host_groups_with_block_order(owner.harness(), true)
            .contains(&groups::BLOCK_ORDER)
    );
    for bad in [json!(true), json!(null), json!("true")] {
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
    f.observe(&reference).await;
    let seen = events(&f, &mut follow);
    let relevant: Vec<_> = seen
        .into_iter()
        .filter(|e| e["mid"] == REPLY && e["type"] != "message_started")
        .collect();
    assert_eq!(
        stamps(&relevant),
        vec![
            ("block_started", Some(1)),
            ("text_delta", Some(1)),
            ("message_finished", None)
        ]
    );
    assert_eq!(f.runner.block_order_mismatches(), 1);
    assert_eq!(
        f.runner
            .store
            .snapshot(&reference, |tx| tx.block_orders(REPLY))
            .unwrap(),
        Some(vec![0, 1])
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
        json!([{"part":"0", "order":0}, {"part":"1", "order":1}])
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
            assert_eq!(
                f.runner
                    .store
                    .snapshot(&reference, |tx| tx.block_orders(REPLY))
                    .unwrap(),
                Some(vec![0])
            );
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
            vec![control(json!({"type":"message_finished", "mid":REPLY}))],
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
async fn block_order_attach_and_reset_reannounce_only_stored_survivors() {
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
    assert_eq!(
        stamps(&rebuilt),
        vec![("display_reset", None), ("block_started", Some(1))]
    );
    assert_eq!(rebuilt[1]["mid"], REPLY);
}

#[test]
fn block_order_ambiguous_deletion_and_reordering_use_identity() {
    use crate::runner::block_order::{reconcile, Block};
    let block = |kind, call| Block::from_start(&json!({"block":kind, "tool_call_id":call}));
    let text = block("text", None);
    let call_a = block("tool_call", Some("a"));
    let call_b = block("tool_call", Some("b"));
    let same_kind = BTreeMap::from([(0, text.clone()), (1, text.clone())]);
    assert_eq!(
        reconcile(&same_kind, &vec![("0".into(), text)], |_| None),
        (vec![0], true)
    );
    let observed = BTreeMap::from([(0, call_a.clone()), (1, call_b.clone())]);
    let reordered = vec![("0".into(), call_b.clone()), ("1".into(), call_a)];
    assert_eq!(
        reconcile(&observed, &reordered, |_| None),
        (vec![0, 1], true)
    );
    assert_eq!(
        reconcile(&observed, &vec![("0".into(), call_b)], |_| None),
        (vec![1], false)
    );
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
    for (order, kind, call) in [
        (0, "text", None),
        (1, "text", None),
        (2, "tool_call", Some(("call_1", "echo"))),
    ] {
        ingest(
            &f,
            &owner,
            vec![block_started(BlockMessage::Mid(REPLY), order, kind, call)],
        )
        .await;
    }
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

#[tokio::test]
async fn block_order_rewrite_adding_a_part_falls_back_and_counts_once() {
    let (f, owner) = ready(crate::runner::host::CLAUDE_CODE).await;
    enable_block_order(&f);
    let mut body = claude_reply();
    store_native(&f, &owner, body.clone()).await;

    let content = body["content"].as_array_mut().unwrap();
    content.remove(0);
    content.push(json!({"type":"text", "text":"new"}));
    replace_claude_reply(&f, &owner, body).await;
    assert_eq!(f.runner.block_order_mismatches(), 1);
    for _ in 0..2 {
        assert_eq!(
            reply_orders(&f, &owner),
            json!([
                {"part":"0", "order":0}, {"part":"1", "order":1}, {"part":"2", "order":2}
            ])
        );
    }
    assert_eq!(f.runner.block_order_mismatches(), 1);
}

#[tokio::test]
async fn block_order_rewrite_leaves_a_message_without_a_row_unordered() {
    let (f, owner) = ready(crate::runner::host::CLAUDE_CODE).await;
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
    assert_eq!(
        reply_orders(&f, &owner),
        json!([
            {"part":"0", "order":0}, {"part":"1", "order":1}
        ])
    );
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
    assert_eq!(
        reconcile(&live, &parts, |order| (order == 1).then_some("kept")),
        (vec![0, 1], true)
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
