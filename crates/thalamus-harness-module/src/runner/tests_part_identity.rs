//! Number prefixes and removal markers for signed reasoning follow retained native
//! part IDs across replacement.
use super::compaction_tests::{hosted, Hosted};
use super::*;
use crate::bridge::shim::Edit;
use crate::compaction::service::StepOutcome;

fn sql(h: &Hosted, statement: &str) {
    h.f.store
        .with_conn_fenced(|conn| conn.execute_batch(statement))
        .unwrap();
}

fn parent(h: &Hosted) -> Value {
    h.f.host
        .session(|s| serde_json::from_str::<Value>(&s.rows[0]).unwrap()["info"]["id"].clone())
}

fn assistant(h: &Hosted, mid: &str, parts: Value) {
    h.f.host.push_raw(
        &json!({"info":{"id":mid,"role":"assistant","parentID":parent(h),
        "finish":"tool-calls","time":{"created":12,"completed":13}},"parts":parts})
        .to_string(),
    );
}

fn sent(outcome: StepOutcome) -> Vec<Edit> {
    let StepOutcome::Send(rendered) = outcome else {
        panic!("step was refused: {outcome:?}")
    };
    rendered.edits
}
fn siblings(signed: bool) -> Value {
    json!([
        {"id":"pending","type":"tool","callID":"never_run","tool":"read","state":{"status":"pending","input":{}}},
        if signed { json!({"id":"reasoning","type":"reasoning","text":"signed reasoning","metadata":{"anthropic":{"signature":"signature"}}}) }
        else { json!({"id":"provider-text","type":"text","text":"provider-bound text","metadata":{"anthropic":{"signature":"signature"}}}) },
        {"id":"ordinary","type":"text","text":"ordinary text must survive"},
        {"id":"done","type":"tool","callID":"already_run","tool":"read","state":{"status":"completed","input":{},"output":"result"}}
    ])
}

#[tokio::test]
#[ignore = "pending S6: shim resync batch becomes a lineage change"]
async fn computed_identity_survives_filtered_sibling_and_reopen() {
    let mut h = hosted();
    h.admit().await;
    assistant(&h, "msg_identity", siblings(false));
    sent(h.step().await);
    forget_hosts(&h.f.host);
    h.restart();
    h.f.runner.recover().await.unwrap();
    h.restart();
    let page = h.read().await;
    let entry = page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["mid"] == "msg_identity")
        .unwrap();
    assert_eq!(entry["message"]["parts"][0]["id"], "provider-text");
    assert_eq!(entry["message"]["parts"][1]["id"], "ordinary");
    assert_eq!(
        entry["tags"][1]["part"], "1",
        "native IDs must not leak onto the old wire"
    );
    let edits =
        h.f.runner
            .store
            .read(&h.session_ref(), |tx| tx.crash_edits())
            .unwrap();
    assert!(edits
        .iter()
        .any(|e| e.mid == "msg_identity" && e.part_key == "pending"));
    let (wire, native): (u32,u32) = h.f.store.with_conn(|conn| conn.query_row("SELECT wire_part,native_position FROM harness_runner_entry_part WHERE session_ref=?1 AND lineage=?2 AND mid='msg_identity' AND native_id='ordinary'",rusqlite::params![h.session_ref(),page["lineage_id"].as_str().unwrap()],|r|Ok((r.get(0)?,r.get(1)?)))).unwrap();
    assert_eq!((wire, native), (1, 2));
    let after = sent(h.step().await);
    assert!(after
        .iter()
        .any(|e| matches!(e, Edit::RemovePart {mid,part:0} if mid == "msg_identity")));
    {
        let mut hosts = h.f.host.sessions.lock().unwrap();
        let session = hosts.values_mut().next_back().unwrap();
        let raw = session
            .rows
            .iter_mut()
            .find(|raw| raw.contains("msg_identity"))
            .unwrap();
        let mut row: Value = serde_json::from_str(raw).unwrap();
        row["parts"].as_array_mut().unwrap().swap(0, 2);
        *raw = row.to_string();
    }
    let reordered = h.read().await;
    let entry = reordered["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["mid"] == "msg_identity")
        .unwrap();
    assert_eq!(entry["message"]["parts"][0]["id"], "ordinary");
    let after = sent(h.step().await);
    assert!(
        after
            .iter()
            .any(|e| matches!(e,Edit::RemovePart{mid,part:2} if mid == "msg_identity")),
        "suppression lost its native ID after reorder: {after:?}"
    );
    {
        let mut hosts = h.f.host.sessions.lock().unwrap();
        let session = hosts.values_mut().next_back().unwrap();
        let raw = session
            .rows
            .iter_mut()
            .find(|raw| raw.contains("msg_identity"))
            .unwrap();
        let mut row: Value = serde_json::from_str(raw).unwrap();
        row["parts"][2] = json!({"id":"pending","type":"text","text":"changed native content"});
        *raw = row.to_string();
    }
    let changed = h.read().await;
    assert!(changed.to_string().contains("changed native content"));
    let after = sent(h.step().await);
    assert!(
        !after
            .iter()
            .any(|e| matches!(e,Edit::RemovePart{mid,part:2} if mid == "msg_identity")),
        "old suppression erased different content: {after:?}"
    );
}

#[tokio::test]
async fn crash_cut_keeps_the_retained_texts_number_prefix() {
    let mut h = hosted();
    h.admit().await;
    assistant(&h, "msg_identity", siblings(false));
    sent(h.step().await);
    // The model's text is numbered whether or not it carries provider state.
    let first = h.read().await;
    for part in [1, 2] {
        assert!(first["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["mid"] == "msg_identity")
            .unwrap()["tags"][part]["tag"]
            .is_string());
    }
    forget_hosts(&h.f.host);
    h.restart();
    h.f.runner.recover().await.unwrap();
    h.restart();
    let page = h.read().await;
    let entry = page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["mid"] == "msg_identity")
        .unwrap();
    assert_eq!(
        entry["message"]["parts"][1]["id"], "ordinary",
        "cut did not shift the part"
    );
    let tag = entry["tags"][1]["tag"].as_str().unwrap();
    sent(h.step().await);
    let after =
        h.f.call(
            &owner(),
            "session.read",
            json!({"lineage_id":page["lineage_id"]}),
        )
        .await
        .unwrap();
    assert_eq!(
        after["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["mid"] == "msg_identity")
            .unwrap()["tags"][1]["tag"],
        tag
    );
}

#[tokio::test]
async fn crash_cut_never_strips_a_retained_ordinary_text_part() {
    let mut h = hosted();
    h.admit().await;
    assistant(&h, "msg_identity", siblings(true));
    h.f.host.answer(&h.f.host.only(), "turn settled", None);
    let view = h.summary_view(2, 1, false).await;
    assert_eq!(h.deliver(&view).await, 1);
    let first = sent(h.step().await);
    assert!(
        first
            .iter()
            .any(|e| matches!(e, Edit::RemovePart { mid, part: 1 } if mid == "msg_identity")),
        "signed reasoning was not stripped: {first:?}"
    );
    forget_hosts(&h.f.host);
    h.restart();
    h.f.runner.recover().await.unwrap();
    h.restart();
    let page = h.read().await;
    let entry = page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["mid"] == "msg_identity")
        .unwrap();
    assert_eq!(
        entry["message"]["parts"][1]["text"],
        "ordinary text must survive"
    );
    let view = h.summary_view(3, 1, false).await;
    assert_eq!(h.deliver(&view).await, 1);
    let after = sent(h.step().await);
    assert!(
        !after
            .iter()
            .any(|e| matches!(e, Edit::RemovePart { mid, part: 2 } if mid == "msg_identity")),
        "signed-reasoning strip removes ordinary text at native part 2: {after:?}"
    );
    assert!(
        after
            .iter()
            .any(|e| matches!(e, Edit::RemovePart { mid, part: 1 } if mid == "msg_identity")),
        "retained signed reasoning was resurrected: {after:?}"
    );
}

async fn has_tag(h: &Hosted, mid: &str, part: usize, tag: &str) -> bool {
    h.read().await["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["mid"] == mid)
        .unwrap()["tags"][part]["tag"]
        == tag
}

fn render_mode(h: &Hosted, enabled: bool) {
    let mut session = h.f.runner.session(&h.session_ref()).unwrap().unwrap();
    session.compaction.as_mut().unwrap().item.render_tags = enabled;
    h.f.runner
        .store
        .write(&h.session_ref(), |tx| tx.put_session(&session, 20))
        .unwrap();
}

/// A part rendered while tags were off, then changed in place: once tags render, it
/// shows its number like any other part.
#[tokio::test]
async fn same_message_changed_content_is_numbered_once_tags_render() {
    let mut h = hosted();
    h.admit().await;
    render_mode(&h, false);
    let original = json!({"id":"same-part","type":"text","text":"original bytes"});
    assistant(&h, "msg_edit", json!([original]));
    sent(h.step().await);
    let first = h.read().await;
    assert!(first["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["mid"] == "msg_edit")
        .unwrap()["tags"][0]
        .get("tag")
        .is_none());
    render_mode(&h, true);
    {
        let mut hosts = h.f.host.sessions.lock().unwrap();
        let s = hosts.values_mut().next().unwrap();
        let row = s
            .rows
            .iter_mut()
            .find(|raw| raw.contains("msg_edit"))
            .unwrap();
        let mut value: Value = serde_json::from_str(row).unwrap();
        value["parts"][0]["text"] = json!("changed bytes");
        *row = value.to_string();
    }
    h.read().await;
    h.restart();
    let view = h.summary_view(3, 1, false).await;
    assert_eq!(h.deliver(&view).await, 1);
    let page = h.read().await;
    let tag = page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["mid"] == "msg_edit")
        .unwrap()["tags"][0]["tag"]
        .as_str()
        .unwrap();
    let after = sent(h.step().await);
    assert!(
        has_tag(&h, "msg_edit", 0, tag).await,
        "the changed part is not numbered: {after:?}"
    );
    assert!(!after
        .iter()
        .any(|e| matches!(e, Edit::RemovePart {mid,part:0} if mid == "msg_edit")));
}

#[tokio::test]
async fn a_failed_identity_transfer_rolls_back_the_replacement_history() {
    let mut h = hosted();
    h.admit().await;
    assistant(&h, "msg_identity", siblings(false));
    sent(h.step().await);
    let before = h.f.runner.session(&h.session_ref()).unwrap().unwrap();
    let before_history = h.f.history();
    sql(&h, "CREATE TRIGGER reject_part_transfer BEFORE INSERT ON runner_compaction_part_map BEGIN SELECT RAISE(ABORT, 'part transfer failed'); END;");
    forget_hosts(&h.f.host);
    h.restart();
    let _ = h.f.runner.recover().await;
    let failed = h.f.runner.session(&h.session_ref()).unwrap().unwrap();
    assert_eq!(failed.lineage, before.lineage);
    assert_eq!(h.f.history(), before_history);
    sql(&h, "DROP TRIGGER reject_part_transfer");
    h.restart();
    h.f.runner.recover().await.unwrap();
    h.restart();
    let page = h.read().await;
    let tag = page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["mid"] == "msg_identity")
        .unwrap()["tags"][1]["tag"]
        .as_str()
        .unwrap();
    let after = sent(h.step().await);
    assert!(
        has_tag(&h, "msg_identity", 1, tag).await,
        "rollback lost the original choice: {after:?}"
    );
}

/// A view of the whole current lineage that changes nothing: its plan has no edit, so
/// it gives no reason to strip anything itself.
async fn keep_view(h: &Hosted, version: u64) -> crate::compaction::contract::view::CompactionView {
    use crate::compaction::contract::{
        lineage::MessageRef,
        view::{CompactionView, ViewRange},
    };
    let page = h.read().await;
    let messages = page["messages"].as_array().unwrap();
    let last = messages.len() as u64 - 1;
    CompactionView::new(
        h.session_ref(),
        version,
        page["lineage_id"].as_str().unwrap(),
        MessageRef {
            ordinal: last,
            mid: messages[last as usize]["mid"].as_str().unwrap().into(),
        },
        vec![ViewRange::keep(0, last + 1)],
    )
}

/// Signed reasoning that an applied view stripped stays stripped after crash recovery
/// removes the tool call a crash left unrun and moves the session to a new lineage,
/// even under a later view that changes nothing before it. The provider already saw
/// that block removed after history that had changed before it; sending it back would
/// show it a signature over a prefix it was not made for. Only the strip record carried
/// to the new lineage keeps it removed: nothing in the later view derives it again.
#[tokio::test]
async fn a_retained_signed_strip_survives_a_crash_cut_under_the_next_view() {
    let mut h = hosted();
    h.admit().await;
    assistant(&h, "msg_identity", siblings(true));
    h.f.host.answer(&h.f.host.only(), "turn settled", None);
    let view = h.summary_view(2, 1, false).await;
    assert_eq!(h.deliver(&view).await, 1);
    let first = sent(h.step().await);
    assert!(
        first
            .iter()
            .any(|e| matches!(e, Edit::RemovePart { mid, part: 1 } if mid == "msg_identity")),
        "signed reasoning was not stripped: {first:?}"
    );
    forget_hosts(&h.f.host);
    h.restart();
    h.f.runner.recover().await.unwrap();
    h.restart();
    let view = keep_view(&h, 3).await;
    assert_eq!(h.deliver(&view).await, 1);
    let after = sent(h.step().await);
    assert!(
        after
            .iter()
            .any(|e| matches!(e, Edit::RemovePart { mid, part: 1 } if mid == "msg_identity")),
        "the retained signed reasoning came back under the next view: {after:?}"
    );
}
