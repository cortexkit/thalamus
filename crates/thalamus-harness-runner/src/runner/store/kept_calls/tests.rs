use super::*;
use crate::StoreAssembly;
use cortexkit_role_llm_runner::output_refs::{Descriptor, Target};
use serde_json::{json, Value};

fn store() -> (tempfile::TempDir, super::super::Store) {
    let dir = tempfile::tempdir().unwrap();
    let (db, _) = crate::tests::open(&dir.path().join("store.db"));
    (dir, super::super::Store::open(db).unwrap())
}

fn keep(tx: &Tx<'_>, mid: &str, calls: &Value) {
    tx.tx
        .execute(
            "INSERT INTO harness_runner_imported_display VALUES (?1,?2,?3,?4)",
            params![tx.session_ref, KIND, mid, calls.to_string()],
        )
        .unwrap();
}

fn call(id: &str, key: &str) -> Value {
    json!({"call":{"tool_call_id":id,"call_key":key,"call_carrier":"runner-maple",
        "dispatched_to":"echo-module","indeterminate":false}})
}

/// A harness can give a later message the id of one that an undo removed, and the later one's
/// calls are new. A rewrite of the history's end removes messages and stores some of them again
/// in the same write: those are the same messages, and keep their calls.
#[test]
fn kept_calls_go_with_their_message_and_return_only_in_the_same_write() {
    let (_dir, store) = store();
    store
        .write("chat", |tx| {
            for mid in ["step-1", "step-2"] {
                keep(tx, mid, &json!([call("call", mid)]));
            }
            Ok(())
        })
        .unwrap();
    let kept = |mid: &str| {
        let read = store.read("chat", |tx| tx.kept_calls(mid)).unwrap();
        read.into_calls().len()
    };
    store
        .write("chat", |tx| {
            tx.cut_kept_calls(&["step-1", "step-2", "step-3"])?;
            tx.return_kept_calls(&["step-0", "step-1"])
        })
        .unwrap();
    assert_eq!((kept("step-1"), kept("step-2")), (1, 0));
    store
        .write("chat", |tx| tx.cut_kept_calls(&["step-1"]))
        .unwrap();
    store
        .write("chat", |tx| tx.return_kept_calls(&["step-1"]))
        .unwrap();
    assert_eq!(kept("step-1"), 0);
}

/// The set of references in a call's arguments is stored under the key this session derives, and
/// a reference to a brought call's output is recorded here. Both name the call as reads do.
#[test]
fn references_name_a_brought_call_by_the_key_it_came_with() {
    let (_dir, store) = store();
    let kept: KeptCall = serde_json::from_value(call("call", "old/call")).unwrap();
    let mut part = serde_json::from_value::<ToolCallPart>(json!({"part":"0",
        "tool_call_id":"call","name":"echo","arguments":"{}","call_key":"new/call"}))
    .unwrap();
    let set = Descriptor::new("set", "new", "rich-ui/1", &[]).with_call_key("new/call");
    part.output_refs = Some(set);
    kept.show(&mut part);
    let named = part.output_refs.unwrap();
    assert_eq!(named.call_key.as_deref(), Some("old/call"));
    assert_eq!(named.call_carrier.as_deref(), Some("runner-maple"));

    let mut target = Target::text("0", Vec::new());
    target.call_key = Some("new/call".into());
    store
        .write("chat", |tx| {
            keep(tx, "new", &json!([call("call", "old/call")]));
            let refer = crate::runner::read::kept::refer;
            refer(tx, "new", "call", &mut target)
        })
        .unwrap();
    assert_eq!(target.call_key.as_deref(), Some("old/call"));
    assert_eq!(target.provider.as_deref(), Some("echo-module"));
}
