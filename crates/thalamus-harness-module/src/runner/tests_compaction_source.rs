//! Compaction read through the store-backed source must answer exactly as it did when
//! it read every entry into one list. Each test drives two fixtures with the same
//! script: one reads the stored lineage incrementally; the other has the runner read
//! the whole lineage and answer every question from the complete list (`FullSlice`,
//! kept as the reference for this comparison). After every step the two must agree
//! on the rendered shim edits and step outcome, every published advance notice (its
//! estimate, usage, model and descent), the tags every page serves, and all other
//! recorded compaction progress, including the estimate the request went out under.
use super::compaction_tests::{hosted, Hosted};
use super::*;
use crate::compaction::{
    contract::{
        lineage::MessageRef,
        view::{CompactionView, PartEdit, ViewRange},
    },
    service::StepOutcome,
};

struct Pair {
    delta: Hosted,
    full: Hosted,
}

impl Pair {
    fn new() -> Self {
        let pair = Self {
            delta: hosted(),
            full: hosted(),
        };
        pair.reference();
        pair
    }
    fn reference(&self) {
        self.full
            .f
            .runner
            .full_slice_compaction
            .store(true, Ordering::SeqCst);
    }
    fn restart(&mut self) {
        self.delta.restart();
        self.full.restart();
        self.reference();
    }
}

/// Run `body` against the store-backed fixture, then against the reference fixture.
macro_rules! both {
    ($pair:expr, |$h:ident| $body:expr) => {{
        let delta = {
            let $h = &$pair.delta;
            $body
        };
        let full = {
            let $h = &$pair.full;
            $body
        };
        (delta, full)
    }};
}

/// The runner mints a native marker's message and part ids from the clock and random
/// letters (`msg_` or `prt_`, twelve hex digits, fourteen letters), so they differ
/// between the two fixtures; every other id is deterministic. Those minted ids are
/// replaced before comparing.
fn normalized(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut at = 0;
    while at < text.len() {
        let rest = &text[at..];
        if (rest.starts_with("msg_") || rest.starts_with("prt_")) && rest.len() >= 30 {
            let id = rest.as_bytes();
            let stamp = id[4..16]
                .iter()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(b));
            let letters = id[16..30].iter().all(u8::is_ascii_alphanumeric);
            let ends = id.get(30).is_none_or(|b| !b.is_ascii_alphanumeric());
            if stamp && letters && ends {
                out.push_str("<minted>");
                at += 30;
                continue;
            }
        }
        let c = rest.chars().next().unwrap();
        out.push(c);
        at += c.len_utf8();
    }
    out
}

fn same(delta: &str, full: &str, what: &str) {
    assert_eq!(normalized(delta), normalized(full), "{what}");
}

/// Pages, notices and compaction progress agree.
async fn agree(pair: &Pair, at: &str) {
    let (a, b) = both!(pair, |h| h.read().await.to_string());
    same(&a, &b, &format!("{at}: pages differ"));
    let (a, b) = both!(pair, |h| {
        let notices = h.bus.notices.lock().unwrap();
        serde_json::to_string(&notices.iter().map(|n| n.to_headers()).collect::<Vec<_>>()).unwrap()
    });
    same(&a, &b, &format!("{at}: notices differ"));
    let (a, b) = both!(pair, |h| h
        .compaction()
        .state_for_test(&h.session_ref())
        .to_string());
    same(&a, &b, &format!("{at}: compaction state differs"));
}

/// A step's outcome for comparison. Its version hashes the edits, so it differs with
/// the minted marker ids the edits name; the edits themselves are compared then.
fn outcome(outcome: &StepOutcome) -> String {
    match outcome {
        StepOutcome::Send(rendered)
            if normalized(&format!("{rendered:?}")).contains("<minted>") =>
        {
            normalized(&format!("{:?}", rendered.edits))
        }
        other => normalized(&format!("{other:?}")),
    }
}

async fn step(pair: &Pair, at: &str) -> StepOutcome {
    let (a, b) = both!(pair, |h| h.step().await);
    assert_eq!(outcome(&a), outcome(&b), "{at}: steps differ");
    agree(pair, at).await;
    a
}

fn push(pair: &Pair, row: Value) {
    for h in [&pair.delta, &pair.full] {
        let mut row = row.clone();
        row["info"]["sessionID"] = json!(h.f.host.session(|s| s.native.clone()));
        h.f.host.push_raw(&row.to_string());
    }
}

fn first_user(h: &Hosted) -> Value {
    h.f.host
        .session(|s| serde_json::from_str::<Value>(&s.rows[0]).unwrap()["info"]["id"].clone())
}

fn assistant(id: &str, finish: &str, parts: Value) -> Value {
    json!({"info": {"id": id, "role": "assistant", "finish": finish, "providerID": "anthropic",
        "modelID": "claude-opus-5", "path": {"cwd": "/project", "root": "/project"},
        "time": {"created": 9000, "completed": 9001},
        "tokens": {"input": 40, "output": 2, "reasoning": 0, "cache": {"read": 3, "write": 1}}},
        "parts": parts})
}

fn user(id: &str, text: &str, model: &str) -> Value {
    json!({"info": {"id": id, "role": "user", "agent": "build",
        "model": {"providerID": "anthropic", "modelID": model}, "time": {"created": 9002}},
        "parts": [{"id": format!("prt_{id}"), "type": "text", "text": text}]})
}

async fn deliver(pair: &Pair, view: &CompactionView, at: &str) {
    both!(pair, |h| h.deliver(view).await);
    agree(pair, at).await;
}

async fn send_turn(pair: &Pair, prompt: &str, send_id: &str) {
    both!(pair, |h| {
        h.f.call(&owner(), "session.send", send(prompt, send_id))
            .await
            .unwrap();
        h.f.host
            .answer(&h.f.host.only(), &format!("answer to {prompt}"), None);
    });
}

fn lineage_and_mids(page: &Value) -> (String, Vec<String>) {
    (
        page["lineage_id"].as_str().unwrap().to_owned(),
        page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| m["mid"].as_str().unwrap().to_owned())
            .collect(),
    )
}

/// Runs a test that drives both sources through the runner's step futures on a 16 MiB
/// stack: in a debug build that nesting overflows the default 2 MiB test thread.
fn on_deep_stack<F>(test: fn() -> F)
where
    F: std::future::Future<Output = ()> + 'static,
{
    std::thread::Builder::new()
        .stack_size(16 << 20)
        .spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(test())
        })
        .unwrap()
        .join()
        .unwrap();
}

#[test]
fn store_reads_match_the_complete_list_across_appends_views_and_restart() {
    on_deep_stack(store_reads_match_across_appends_views_and_restart);
}

async fn store_reads_match_across_appends_views_and_restart() {
    let mut pair = Pair::new();
    both!(pair, |h| h.admit().await);
    agree(&pair, "admitted").await;
    step(&pair, "Setup's initial plan").await;
    // Model text carrying provider state keeps its first render choice (no prefix);
    // plain model text and a finished tool output are tagged; a multibyte text and a
    // tool input count their serialized bytes in the estimate.
    push(
        &pair,
        assistant(
            "msg_9100",
            "stop",
            json!([{"id": "prt_9100", "type": "text", "text": "stateful é", "metadata": {"anthropic": {"id": "x"}}}]),
        ),
    );
    push(
        &pair,
        assistant(
            "msg_9101",
            "tool-calls",
            json!([{"id": "prt_9101a", "type": "text", "text": "plain ünïcode"},
                {"id": "prt_9101b", "type": "tool", "callID": "c9", "tool": "read",
                 "state": {"status": "completed", "input": {"filePath": "/ä"}, "output": "out"}}]),
        ),
    );
    step(&pair, "after appends").await;
    step(&pair, "unchanged").await;
    let summary = pair.delta.summary_view(2, 1, false).await;
    let older = pair.delta.summary_view(1, 1, false).await;
    deliver(&pair, &summary, "newer view stored").await;
    deliver(&pair, &older, "older view stale").await;
    step(&pair, "newer view applied").await;
    let page = pair.delta.read().await;
    let (lineage, mids) = lineage_and_mids(&page);
    let session_ref = pair.delta.session_ref();
    // A part edit naming a part the message lacks is refused.
    let unknown_part = CompactionView::new(
        session_ref.clone(),
        3,
        lineage.clone(),
        MessageRef {
            ordinal: 3,
            mid: mids[3].clone(),
        },
        vec![ViewRange::keep_with_edits(
            0,
            4,
            vec![PartEdit::drop(1, mids[1].clone(), "7")],
        )],
    );
    deliver(&pair, &unknown_part, "unknown part refused").await;
    step(&pair, "after a refused view").await;
    // A view whose coverage names another message is discarded.
    let wrong_prefix = CompactionView::new(
        session_ref.clone(),
        4,
        lineage.clone(),
        MessageRef {
            ordinal: 1,
            mid: "msg_not_here".into(),
        },
        vec![ViewRange::replace(0, 2, json!([]).to_string())],
    );
    deliver(&pair, &wrong_prefix, "wrong prefix discarded").await;
    step(&pair, "after a discarded view").await;
    // A view with a replacement, a replaced part and a dropped part.
    let edited = CompactionView::new(
        session_ref.clone(),
        5,
        lineage.clone(),
        MessageRef {
            ordinal: 3,
            mid: mids[3].clone(),
        },
        vec![
            ViewRange::replace(
                0,
                1,
                json!([{"info": {"role": "user"}, "parts": [{"type": "text", "text": "x"}]}])
                    .to_string(),
            ),
            ViewRange::keep_with_edits(
                1,
                4,
                vec![
                    PartEdit::replace(
                        1,
                        mids[1].clone(),
                        "0",
                        json!({"type": "text", "text": "shorter"}).to_string(),
                    ),
                    PartEdit::drop(3, mids[3].clone(), "1"),
                ],
            ),
        ],
    );
    deliver(&pair, &edited, "edited view stored").await;
    step(&pair, "edited view applied").await;
    send_turn(&pair, "another turn", "second").await;
    step(&pair, "after a new turn").await;
    pair.restart();
    step(&pair, "first step after restart").await;
    push(
        &pair,
        assistant(
            "msg_9200",
            "stop",
            json!([{"id": "prt_9200", "type": "text", "text": "after restart"}]),
        ),
    );
    step(&pair, "append after restart").await;
}

#[tokio::test]
async fn store_reads_match_the_complete_list_for_a_view_deferred_by_signed_reasoning() {
    let pair = Pair::new();
    both!(pair, |h| h.admit().await);
    step(&pair, "initial").await;
    // Signed reasoning in an unfinished turn: a view that changes the prefix before it
    // waits until the turn completes.
    push(
        &pair,
        assistant(
            "msg_9300",
            "tool-calls",
            json!([{"id": "prt_9300a", "type": "reasoning", "text": "thinking", "metadata": {"anthropic": {"signature": "sig"}}},
                {"id": "prt_9300b", "type": "text", "text": "working"}]),
        ),
    );
    step(&pair, "signed reasoning appended").await;
    let view = pair.delta.summary_view(1, 1, false).await;
    deliver(&pair, &view, "view stored").await;
    step(&pair, "view deferred").await;
    step(&pair, "still deferred").await;
    // A new user message completes the turn: the deferred view now applies, stripping
    // the completed reasoning.
    push(&pair, user("msg_9301", "next question", "claude-opus-5"));
    step(&pair, "deferred view applied").await;
    step(&pair, "applied view unchanged").await;
}

#[tokio::test]
async fn store_reads_match_the_complete_list_for_tag_only_and_untagged_sessions() {
    for render_tags in [true, false] {
        let mut pair = Pair::new();
        let mut session_plan = worker_plan();
        session_plan["render_tags"] = json!(render_tags);
        both!(pair, |h| {
            let mut params = send("tag only héllo", "first");
            params["plan"] = session_plan.clone();
            h.f.call(&owner(), "session.send", params).await.unwrap();
            h.f.host.answer(&h.f.host.only(), "first answer", None);
        });
        agree(&pair, "admitted").await;
        let outcome = step(&pair, "first step").await;
        if !render_tags {
            assert_eq!(
                outcome,
                StepOutcome::Send(crate::compaction::service::Rendered {
                    version: 0,
                    edits: vec![]
                })
            );
        }
        push(
            &pair,
            assistant(
                "msg_9400",
                "stop",
                json!([{"id": "prt_9400", "type": "text", "text": "stateful", "metadata": {"openai": {"itemId": "i"}}},
                    {"id": "prt_9401", "type": "text", "text": "plain"}]),
            ),
        );
        step(&pair, "after append").await;
        pair.restart();
        step(&pair, "after restart").await;
        send_turn(&pair, "second turn", "second").await;
        step(&pair, "second turn").await;
    }
}

#[test]
fn store_reads_match_the_complete_list_across_a_host_edit_a_crash_cut_and_a_native_cut() {
    on_deep_stack(store_reads_match_across_a_host_edit_a_crash_cut_and_a_native_cut);
}

async fn store_reads_match_across_a_host_edit_a_crash_cut_and_a_native_cut() {
    let mut pair = Pair::new();
    both!(pair, |h| h.admit().await);
    send_turn(&pair, "second", "second").await;
    step(&pair, "two turns").await;
    let before = pair.delta.read().await;
    // The host edits the first answer: a new lineage keeps the unchanged prefix's tags
    // and names it as the descent.
    both!(pair, |h| {
        let mut hosts = h.f.host.sessions.lock().unwrap();
        let s = hosts.values_mut().next().unwrap();
        let mut row: Value = serde_json::from_str(&s.rows[1]).unwrap();
        row["parts"][0]["text"] = json!("edited reply");
        s.rows[1] = row.to_string();
    });
    agree(&pair, "host edit").await;
    let after = pair.delta.read().await;
    assert_ne!(after["lineage_id"], before["lineage_id"]);
    // The descent is what comparing both complete lineages entry by entry finds.
    let read = |page: &Value| -> Vec<thalamus_runner_core::compaction::notice::ReadEntry> {
        page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| thalamus_runner_core::compaction::notice::ReadEntry {
                ordinal: m["ordinal"].as_u64().unwrap(),
                message: m["message"].clone(),
            })
            .collect()
    };
    let expected = thalamus_runner_core::compaction::notice::shared_prefix(
        before["lineage_id"].as_str().unwrap(),
        &read(&before),
        &read(&after),
    )
    .expect("the first message is unchanged");
    let descent = pair
        .delta
        .bus
        .notices
        .lock()
        .unwrap()
        .iter()
        .find(|n| n.lineage_id == after["lineage_id"].as_str().unwrap())
        .and_then(|n| n.descends_from.clone())
        .expect("the new lineage names its descent");
    assert_eq!(descent, expected);
    assert_eq!(after["messages"][0]["tags"], before["messages"][0]["tags"]);
    step(&pair, "after host edit").await;
    // A crash leaves a never-dispatched call: recovery cuts it on a new lineage.
    let parent = first_user(&pair.delta);
    push(
        &pair,
        json!({"info": {"id": "msg_cut", "role": "assistant", "parentID": parent,
            "finish": "tool-calls", "time": {"created": 12, "completed": 13}},
            "parts": [{"id": "prt_cut", "type": "tool", "callID": "never_dispatched", "tool": "read",
                "state": {"status": "pending", "input": {"filePath": "/never"}}}]}),
    );
    agree(&pair, "pending call stored").await;
    for h in [&pair.delta, &pair.full] {
        forget_hosts(&h.f.host);
    }
    pair.restart();
    both!(pair, |h| h.f.runner.recover().await.unwrap());
    agree(&pair, "crash cut").await;
    step(&pair, "after crash cut").await;
    // A view with a native cut: the marker is written once it applies, and later steps
    // insert the summary before the retained tail.
    let cut = pair.delta.summary_view(1, 0, true).await;
    deliver(&pair, &cut, "cut view stored").await;
    step(&pair, "cut view applied").await;
    let markers = pair.delta.f.host.session(|s| s.markers.len());
    assert_eq!(markers, 1, "the native marker was written");
    step(&pair, "after the marker").await;
    send_turn(&pair, "after the cut", "third").await;
    step(&pair, "tail grows").await;
}

#[tokio::test(start_paused = true)]
async fn store_reads_match_the_complete_list_for_overflow_holds_and_measured_overhead() {
    let pair = Pair::new();
    both!(pair, |h| h.admit().await);
    both!(pair, |h| h.f.runner.compaction_limits(
        &h.session_ref(),
        Some(1_000),
        None
    ));
    step(&pair, "below the ceiling").await;
    // The provider measured the request: the overhead beyond message text is learned.
    push(
        &pair,
        assistant(
            "msg_9500",
            "stop",
            json!([{"id": "prt_9500", "type": "text", "text": "ok"}]),
        ),
    );
    step(&pair, "overhead learned").await;
    // A provider overflow refusal pauses the next step for a ride naming its limit, and
    // the hold ends at the ceiling.
    push(
        &pair,
        json!({"info": {"id": "msg_9501", "role": "assistant", "time": {"created": 9, "completed": 9},
            "finish": "error", "error": {"name": "ContextOverflowError",
            "data": {"message": "prompt is too long: 300 tokens > 200 maximum"}}}, "parts": []}),
    );
    step(&pair, "overflow hold").await;
    let rides = both!(pair, |h| {
        h.mc.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|c| c["method"] == "compaction.ride")
            .map(|c| {
                let mut params = c["params"].clone();
                params.as_object_mut().unwrap().remove("request_id");
                params
            })
            .collect::<Vec<_>>()
    });
    assert!(!rides.0.is_empty(), "the overflow asked for a ride");
    assert_eq!(rides.0, rides.1, "ride requests differ");
    // A user message on another model rides once more for the model change.
    push(&pair, user("msg_9502", "switch", "claude-sonnet-5"));
    step(&pair, "model change").await;
    let view = pair.delta.summary_view(1, 1, false).await;
    deliver(&pair, &view, "smaller view").await;
    step(&pair, "after the view").await;
}
