//! Durable references use the writing step's numbers, not a reader's current view.
use super::*;
use cortexkit_role_llm_runner::output_refs as wire;

async fn setup() -> (Fixture, SessionRecord) {
    let f = fixture();
    f.call(&owner(), "session.send", send("input", "start"))
        .await
        .unwrap();
    let key = owner().session_ref().unwrap();
    let mut session = f.runner.session(&key).unwrap().unwrap();
    session.render_tags = true;
    f.runner
        .store
        .write(&key, |tx| tx.put_session(&session, 1_000_000))
        .unwrap();
    (f, session)
}

fn insert(tx: &store::Tx<'_>, session: &SessionRecord, message: &Value) -> rusqlite::Result<()> {
    let raw = message.to_string();
    tx.ingest_window(
        session,
        &[store::window::WindowInput {
            entry: store::transcript::NewEntry {
                raw: &raw,
                written_at: 1_000_000,
                run_id: None,
                delivered_as: None,
                tag_rendered: false,
            },
            tags: &[],
        }],
        None,
    )?;
    Ok(())
}

fn output() -> Value {
    json!({"info":{"id":"source","role":"assistant","time":{"created":1_000_001,"completed":1_000_002}},"parts":[{"id":"source-part","type":"tool","tool":"read","callID":"source-call","state":{"status":"completed","input":{},"output":"fixed output"}}]})
}

fn reply(text: &str) -> Value {
    json!({"info":{"id":"reply","role":"assistant","time":{"created":1_000_003,"completed":1_000_004}},"parts":[{"id":"reply-text","type":"text","text":text}]})
}

#[tokio::test]
async fn a_held_snapshot_keeps_its_call_key_and_placeholder() {
    let (f, _) = setup().await;
    let target = wire::Target::text("0", b"held placeholder".to_vec())
        .with_tool("held-call", "read", "provider")
        .held();
    let mut resolution = wire::Resolution::new();
    resolution.reply("$$tc(7)", &BTreeMap::from([(7, target)]), &mut || {
        "held-ref".into()
    });
    let descriptor =
        wire::Descriptor::new("held-set", "held-message", "rich-ui/1", &resolution.records);
    let key = owner().session_ref().unwrap();
    f.runner
        .store
        .write(&key, |tx| tx.put_output_ref_set(&descriptor, &resolution))
        .unwrap();
    let mut late = resolution.clone();
    late.records[0].state = "resolved".into();
    late.snapshots.clear();
    let late_descriptor =
        wire::Descriptor::new("held-set", "held-message", "rich-ui/1", &late.records);
    f.runner
        .store
        .write(&key, |tx| tx.put_output_ref_set(&late_descriptor, &late))
        .unwrap();
    let record = f
        .runner
        .store
        .snapshot(&key, |tx| tx.output_ref_record("held-ref"))
        .unwrap()
        .unwrap();
    assert_eq!(record.state, "held");
    assert_eq!(record.call_key.as_deref(), Some("held-call"));
    assert_eq!(
        f.runner
            .output_refs(
                &owner(),
                "session.output_ref_read",
                &json!({"ref_id":"held-ref","offset":0,"length":100})
            )
            .unwrap()["data"],
        "aGVsZCBwbGFjZWhvbGRlcg=="
    );
}

#[tokio::test]
async fn foreign_reference_is_unknown_before_content_lookup() {
    let (f, _) = setup().await;
    let mut resolution = wire::Resolution::new();
    resolution.reply(
        "$$tc(1)",
        &BTreeMap::from([(
            1,
            wire::Target::text("0", b"secret".to_vec()).with_tool("call", "read", "provider"),
        )]),
        &mut || "foreign-ref".into(),
    );
    let descriptor = wire::Descriptor::new(
        "foreign-set",
        "foreign-mid",
        "rich-ui/1",
        &resolution.records,
    );
    f.runner
        .store
        .write("another-session", |tx| {
            tx.put_output_ref_set(&descriptor, &resolution)
        })
        .unwrap();
    // Any attempted content lookup now fails, making the admission ordering observable.
    f.store
        .with_conn_fenced(|tx| tx.execute_batch("DROP TABLE harness_runner_output_ref_content"))
        .unwrap();
    for (method, params) in [
        ("session.output_refs", json!({"set_id":"foreign-set"})),
        (
            "session.output_ref_read",
            json!({"ref_id":"foreign-ref","offset":0,"length":0}),
        ),
    ] {
        assert_eq!(
            f.runner
                .output_refs(&owner(), method, &params)
                .unwrap_err()
                .code,
            "unknown_ref"
        );
    }
}

#[tokio::test]
async fn published_output_ref_records_and_descriptor_are_served_unchanged() {
    let (f, _) = setup().await;
    let vector: Value =
        serde_json::from_str(cortexkit_role_llm_runner::vectors::file("output-refs.json").unwrap())
            .unwrap();
    let mut resolution = wire::Resolution::new();
    resolution.records = serde_json::from_value(vector["records"].clone()).unwrap();
    resolution.snapshots.insert(
        resolution.records[0].sha256.clone().unwrap(),
        b"output".to_vec(),
    );
    let descriptor: wire::Descriptor =
        serde_json::from_value(vector["descriptor"].clone()).unwrap();
    f.runner
        .store
        .write(&owner().session_ref().unwrap(), |tx| {
            tx.put_output_ref_set(&descriptor, &resolution)
        })
        .unwrap();
    assert_eq!(
        f.runner
            .output_refs(&owner(), "session.output_refs", &json!({"set_id":"set-1"}))
            .unwrap()["records"],
        vector["records"]
    );
    assert_eq!(
        f.runner
            .output_refs(&owner(), "session.output_ref_read", &vector["read"])
            .unwrap(),
        vector["read_reply"]
    );
    let mut row = cortexkit_role_llm_runner::display::DisplayRow::new("assistant", vec![]);
    f.runner
        .store
        .snapshot(&owner().session_ref().unwrap(), |tx| {
            super::super::output_refs::display(tx, "mid-1", &mut row)
        })
        .unwrap();
    assert_eq!(json!(row)["output_refs"], vector["descriptor"]);
}
