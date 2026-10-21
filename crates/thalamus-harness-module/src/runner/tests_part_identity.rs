//! Prefix choices and removal markers for signed reasoning follow retained native
//! part IDs across replacement.
use super::compaction_tests::{hosted, Hosted};
use super::*;
use crate::bridge::shim::{Edit, Field};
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
async fn crash_cut_preserves_the_retained_texts_first_render_choice() {
    let mut h = hosted();
    h.admit().await;
    assistant(&h, "msg_identity", siblings(false));
    let first = sent(h.step().await);
    assert!(first
        .iter()
        .any(|e| matches!(e, Edit::Prepend { mid, part: 2, .. } if mid == "msg_identity")));
    assert!(!first
        .iter()
        .any(|e| matches!(e, Edit::Prepend { mid, part: 1, .. } if mid == "msg_identity")));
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
    let after = sent(h.step().await);
    assert!(
        after
            .iter()
            .any(|e| matches!(e, Edit::Prepend { mid, part: 2, text, .. }
        if mid == "msg_identity" && text == &format!("{tag} "))),
        "ordinary text inherited provider-text's false decision after cut: {after:?}"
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

fn prefixes(edits: &[Edit], mid: &str, part: u32, tag: &str) -> bool {
    edits.iter().any(|e| {
        matches!(e, Edit::Prepend { mid: m, part: p, field: Field::Text, text }
        if m == mid && *p == part && text == &format!("{tag} "))
    })
}

fn render_mode(h: &Hosted, enabled: bool) {
    let mut session = h.f.runner.session(&h.session_ref()).unwrap().unwrap();
    session.compaction.as_mut().unwrap().item.render_tags = enabled;
    h.f.runner
        .store
        .write(&h.session_ref(), |tx| tx.put_session(&session, 20))
        .unwrap();
}

async fn edit_same_part(provider_state: bool) {
    let mut h = hosted();
    h.admit().await;
    if !provider_state {
        render_mode(&h, false);
    }
    let original = if provider_state {
        json!({"id":"same-part","type":"text","text":"original bytes","metadata":{"anthropic":{"signature":"signature"}}})
    } else {
        json!({"id":"same-part","type":"text","text":"original bytes"})
    };
    assistant(&h, "msg_edit", json!([original]));
    let first = sent(h.step().await);
    assert!(!first
        .iter()
        .any(|e| matches!(e, Edit::Prepend { mid, .. } if mid == "msg_edit")));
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
        if provider_state {
            value["parts"][0]
                .as_object_mut()
                .unwrap()
                .remove("metadata");
        } else {
            value["parts"][0]["text"] = json!("changed bytes");
        }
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
        prefixes(&after, "msg_edit", 0, tag),
        "changed part inherited its previous false choice: {after:?}"
    );
    assert!(!after
        .iter()
        .any(|e| matches!(e, Edit::RemovePart {mid,part:0} if mid == "msg_edit")));
}

#[tokio::test]
async fn same_message_changed_content_starts_a_fresh_render_choice() {
    edit_same_part(false).await;
}

#[tokio::test]
async fn same_message_changed_provider_state_starts_a_fresh_render_choice() {
    edit_same_part(true).await;
}

#[tokio::test]
async fn crash_cut_preserves_a_retained_texts_omitted_prefix() {
    let mut h = hosted();
    h.admit().await;
    render_mode(&h, false);
    assistant(&h, "msg_identity", siblings(false));
    let first = sent(h.step().await);
    assert!(!first
        .iter()
        .any(|e| matches!(e, Edit::Prepend { mid, part: 2, .. } if mid == "msg_identity")));
    render_mode(&h, true);
    forget_hosts(&h.f.host);
    h.restart();
    h.f.runner.recover().await.unwrap();
    h.restart();
    let view = h.summary_view(3, 1, false).await;
    assert_eq!(h.deliver(&view).await, 1);
    let after = sent(h.step().await);
    assert!(
        !after
            .iter()
            .any(|e| matches!(e, Edit::Prepend { mid, part: 2, .. } if mid == "msg_identity")),
        "retained false choice was erased: {after:?}"
    );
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
        prefixes(&after, "msg_identity", 2, tag),
        "rollback lost the original choice: {after:?}"
    );
}

#[tokio::test]
async fn crash_cut_without_native_ids_preserves_a_retained_omitted_prefix() {
    let mut h = hosted();
    h.admit().await;
    render_mode(&h, false);
    let mut parts = siblings(false);
    for part in parts.as_array_mut().unwrap() {
        part.as_object_mut().unwrap().remove("id");
    }
    assistant(&h, "msg_identity", parts);
    sent(h.step().await);
    render_mode(&h, true);
    forget_hosts(&h.f.host);
    h.restart();
    h.f.runner.recover().await.unwrap();
    h.restart();
    let view = h.summary_view(3, 1, false).await;
    assert_eq!(h.deliver(&view).await, 1);
    let after = sent(h.step().await);
    assert!(
        !after
            .iter()
            .any(|e| matches!(e, Edit::Prepend {mid,part:2,..} if mid == "msg_identity")),
        "an exact retained part lost its omitted-prefix choice: {after:?}"
    );
}
