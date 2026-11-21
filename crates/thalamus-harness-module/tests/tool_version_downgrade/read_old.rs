//! Test driver compiled only in the historical tree. All store reads use that
//! tree's own row decoders.

use super::{store::tool_call_records::CallState, store::Store, RunRecord};
use serde_json::Value;
use std::path::PathBuf;

#[test]
fn pre_tool_versions_runner_lists_the_new_stores_records() {
    let dir = PathBuf::from(
        std::env::var_os("THALAMUS_TOOL_VERSION_DOWNGRADE_DIR").expect("current writer's fixture"),
    );
    let expected: Value =
        serde_json::from_slice(&std::fs::read(dir.join("expected.json")).unwrap()).unwrap();
    let path = dir.join("store.db");
    assert!(path.is_file(), "the current writer's database is missing");
    let (db, _) = crate::tests::open(&path);
    let store = Store::open(db).expect("the historical runner opens the current store");
    let reference = expected["session_ref"].as_str().unwrap();

    let (runs, legacy, refused) = store
        .read(reference, |tx| {
            Ok((
                tx.runs::<RunRecord>()?,
                tx.tool_call_record(expected["legacy"]["key"].as_str().unwrap())?,
                tx.tool_call_record(expected["refused"]["key"].as_str().unwrap())?,
            ))
        })
        .expect("the historical runner decodes run and dispatch records");
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].run_id, expected["run_id"]);
    assert_eq!(runs[0].lineage, expected["lineage"]);
    assert_eq!(runs[0].state, "active");
    assert_eq!(runs[0].start_message.as_deref(), Some("msg_user"));

    let legacy = legacy.expect("the tp1 call");
    let refused = refused.expect("the tp2 call");
    assert_eq!(legacy.state, CallState::Done);
    assert_eq!(refused.state, CallState::Done);
    assert!(legacy.schema_pin.starts_with("tp1:read:"));
    assert!(refused.schema_pin.starts_with("tp2:bash:"));
    assert_eq!(legacy.schema_pin, expected["legacy"]["pin"]);
    assert_eq!(refused.schema_pin, expected["refused"]["pin"]);
    assert_eq!(legacy.outcome.unwrap(), expected["legacy"]["result"]);
    let result = refused.outcome.expect("the settled provider refusal");
    assert_eq!(result["outcome"], "provider_error");
    assert_eq!(result["code"], "tool_major_changed");
    assert_eq!(result, expected["refused"]["result"]);

    let events = store.events_after(reference, None, 100).unwrap();
    assert!(events
        .iter()
        .any(|(_, event)| event["event"] == "run_started"));
    assert!(events
        .iter()
        .all(|(_, event)| event["event"]["type"] != "tool_changed"));
}
