use super::*;
use cortexkit_role_compaction::part::PartBody;
use serde_json::json;

#[test]
fn imported_opencode_ranges_leave_out_unrun_calls_of_settled_replies() {
    let mut rows = vec![
        json!({"id":"question", "type":"user", "time":{"created":1}, "text":"first"}),
        json!({"id":"cut", "type":"assistant", "time":{"created":2}, "content":[
            {"type":"text", "text":"I started"},
            {"type":"tool", "id":"call", "name":"example", "state":{"status":"running","input":{}}}
        ]}),
        json!({"id":"marker", "type":"compaction", "time":{"created":3}}),
        json!({"id":"model", "type":"model-switched", "time":{"created":4}}),
        json!({"id":"next", "type":"user", "time":{"created":5}, "text":"next"}),
        json!({"id":"failed", "type":"assistant", "time":{"created":6}, "finish":"error",
            "error":{"type":"api"}, "content":[{"type":"text","text":"not replayed"}]}),
    ];
    let known = import_known(OPENCODE2, &mut rows).unwrap();
    assert!(known.media_sizes.contains("question"));
    let (entries, ranges) = map_numbered_rows(OPENCODE2, &rows, &known, 1, 40).unwrap();
    assert_eq!(
        ranges,
        vec![
            ("question".into(), Some((41, 41))),
            ("cut".into(), Some((42, 42))),
            ("model".into(), None),
            ("next".into(), Some((43, 43))),
            ("failed".into(), None),
        ]
    );
    assert_eq!(
        entries
            .iter()
            .map(|entry| entry.ordinal)
            .collect::<Vec<_>>(),
        [1, 2, 3, 4, 5]
    );
    assert!(entries[1].parts[1].omitted);
    assert!(entries[4].parts[0].omitted);

    let dir = tempfile::tempdir().unwrap();
    let (store, _ledger) = crate::tests::open(&dir.path().join("store.db"));
    store
        .with_conn_fenced(|tx| super::super::store::seed_omitted_parts(tx, "imported", &entries))
        .unwrap();
    let recorded = |mid| {
        store
            .with_read(|conn| super::super::store::recorded_for_message(conn, "imported", mid))
            .unwrap()
    };
    assert_eq!(recorded("cut"), HashSet::from(["1".into()]));
    assert_eq!(recorded("failed"), HashSet::from(["0".into()]));
    assert!(recorded("question").is_empty());
}

#[test]
fn imported_pi_uses_the_active_paths_last_edit_and_fresh_intake_facts() {
    let mut rows = vec![
        json!({"id":"question", "type":"message", "timestamp":"2026-01-01T00:00:00Z", "message":{
            "role":"user", "timestamp":1, "content":[{"type":"text", "text":"old"}]}}),
        json!({"id":"answer", "type":"message", "timestamp":"2026-01-01T00:00:01Z", "message":{
            "role":"assistant", "timestamp":2, "api":"openai-responses", "content":[
                {"type":"thinking", "thinking":"internal", "thinkingSignature":"signature"},
                {"type":"text", "text":"answer"}]}}),
        json!({"id":"edit1", "type":"context_edit", "targetId":"question", "replacement":null}),
        json!({"id":"edit2", "type":"context_edit", "targetId":"question", "replacement":{"content":[
            {"type":"text", "text":"edited"}, {"type":"text", "text":"another part"}]}}),
    ];
    let known = import_known(PI, &mut rows).unwrap();
    assert!(known.media_sizes.contains("question"));
    assert!(known.pi_encrypted.contains("answer"));
    let (entries, ranges) = map_numbered_rows(PI, &rows, &known, 1, 72).unwrap();
    assert_eq!(
        ranges,
        [
            ("question".into(), Some((73, 74))),
            ("answer".into(), Some((75, 75)))
        ]
    );
    assert!(matches!(&entries[0].parts[0].body, PartBody::Text { text } if &text[..] == "edited"));
}
