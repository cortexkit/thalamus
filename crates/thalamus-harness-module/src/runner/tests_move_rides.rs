use crate::runner::{stand_in, store::window::WindowCut, tool_result, Binding, SendRecord};
use crate::runner_snapshot;
use serde_json::{json, Value};

fn send(id: &str, lineage: &str, mid: &str, forms: bool) -> SendRecord {
    let call_key = format!("{mid}/read-call");
    let entry_mid = tool_result::entry_mid(id);
    let mut record = json!({
        "send_id":id, "sender":"magic-context", "lineage":lineage, "fields":{},
        "delivery":"tool_result", "state":"accepted", "run_id":"old-run",
        "delivery_id":format!("old-{id}"), "first":false, "accepted_at":100,
        "delivered":{"as":"step", "ref":call_key}, "marks":{"speaks_for":{"agent_id":"person"}},
        "ordered":{"sender":"magic-context", "modes":["tool_result"], "dedupe_key":id,
            "landed_as":"tool_result", "proof_id":format!("proof-{id}"), "template":"clock",
            "tool_result":{"mid":mid, "part":0, "call_key":call_key,
                "rendered":format!("\n\nClock note {id}"), "at":101, "entry_mid":entry_mid,
                "entry":json!({"id":entry_mid,"text":format!("Clock note {id}")}).to_string()}}
    });
    if forms {
        record["ordered"]["tool_result"]["forms"] = json!(["tool_result"]);
    }
    serde_json::from_value(record).unwrap()
}

async fn history(f: &stand_in::Fixture, owner: &Binding, reference: &str) -> (String, Vec<Value>) {
    f.call(
        owner,
        "session.send",
        json!({"prompt":"Check the clock.", "send_id":"turn",
        "model":{"provider":"anthropic","model":"claude-opus-5"}}),
    )
    .await
    .unwrap();
    f.handover_finished(reference).await;
    for (mid, time) in [("tool-early", 102), ("tool-late", 103)] {
        f.host
            .push(json!({"id":mid, "type":"assistant", "finish":"tool-calls",
            "time":{"created":time,"completed":time}, "content":[{"type":"tool",
            "id":"read-call", "name":"read", "state":{"status":"completed",
            "input":{"filePath":"/clock"}, "content":[{"type":"text","text":"ok"}]}}]}));
    }
    f.host.answer(&f.host.only(), "Done.");
    f.observe(reference).await;
    let rows = f.host.session(|host| host.rows.clone());
    f.runner
        .record_opencode2_output_refs(reference, &rows)
        .await;
    let session = f.runner.session(reference).unwrap().unwrap();
    (session.lineage, rows)
}

fn snapshot(f: &stand_in::Fixture, reference: &str) -> Result<Vec<u8>, runner_snapshot::Error> {
    f.store
        .with_conn_fenced(|tx| Ok(runner_snapshot::snapshot(tx, reference)))
        .unwrap()
}

fn put(f: &stand_in::Fixture, reference: &str, sends: &[SendRecord]) {
    f.runner
        .store
        .write(reference, |tx| {
            for send in sends {
                tx.put_send(&send.send_id, send)?;
            }
            Ok(())
        })
        .unwrap();
}

#[tokio::test]
async fn an_unlanded_ride_refuses_the_snapshot_until_it_lands() {
    let f = stand_in::fixture();
    let owner = stand_in::owner();
    let reference = owner.session_ref().unwrap();
    let (lineage, _) = history(&f, &owner, &reference).await;
    let landed = send("queued", &lineage, "tool-late", true);
    let mut queued = landed.clone();
    queued.ordered.as_mut().unwrap().tool_result = None;
    queued.ordered.as_mut().unwrap().landed_as = None;
    queued.delivered = None;
    queued.delivery.clear();
    queued.prompt = Some("Clock note queued".into());
    put(&f, &reference, &[queued]);
    assert_eq!(snapshot(&f, &reference).unwrap_err().code(), "send_queued");
    put(&f, &reference, &[landed]);
    snapshot(&f, &reference).expect("a settled ride should travel");
    put(
        &f,
        &reference,
        &[send("dangling", &lineage, "unknown-carrier", true)],
    );
    assert_eq!(
        snapshot(&f, &reference).unwrap_err().code(),
        "dangling_runner_state_reference"
    );
}

async fn served(
    f: &stand_in::Fixture,
    owner: &Binding,
    reference: &str,
    rows: &[Value],
) -> (String, Vec<u8>) {
    let read = f
        .runner
        .dispatch(
            owner,
            br#"{"method":"session.read","params":{"from_ordinal":1,"limit":1,"include_display_facts":true}}"#,
        )
        .await
        .unwrap();
    let session = f.runner.session(reference).unwrap().unwrap();
    let carriers: Vec<_> = rows
        .iter()
        .filter(|row| matches!(row["id"].as_str(), Some("tool-early" | "tool-late")))
        .collect();
    let known = f
        .runner
        .compaction_known(reference, &session, &carriers)
        .await
        .unwrap();
    let entries = crate::neutral::opencode2::entries(&carriers, 2, &known).unwrap();
    (read, serde_json::to_vec(&entries).unwrap())
}

fn messages(read: &str) -> &str {
    #[derive(serde::Deserialize)]
    struct Read<'a> {
        #[serde(borrow)]
        messages: &'a serde_json::value::RawValue,
    }
    serde_json::from_str::<Read<'_>>(read)
        .unwrap()
        .messages
        .get()
}

#[tokio::test]
async fn landed_rides_round_trip_inside_and_below_the_window() {
    let source = stand_in::fixture();
    let owner = stand_in::owner();
    let reference = owner.session_ref().unwrap();
    let (lineage, rows) = history(&source, &owner, &reference).await;
    let sends = [
        send("legacy", &lineage, "tool-early", false),
        send("current", &lineage, "tool-late", true),
    ];
    put(&source, &reference, &sends);
    source
        .runner
        .store
        .write(&reference, |tx| {
            let first = tx.entry_ordinal(&lineage, "tool-late")?.unwrap();
            assert!(tx.entry_ordinal(&lineage, "tool-early")?.unwrap() < first);
            tx.advance_window(
                &lineage,
                &WindowCut {
                    first_ordinal: first,
                    first_mid: "tool-late".into(),
                    mid: "marker".into(),
                    summary_mid: "summary".into(),
                    digest: "digest".into(),
                    marker_written_at: None,
                    head: None,
                },
            )?;
            assert!(tx.entry_ordinal(&lineage, "tool-early")?.is_none());
            Ok(())
        })
        .unwrap();

    crate::runner_tests::runner_tests_body_reads::serve_messages(&source).await;
    let cut = snapshot(&source, &reference).unwrap();
    let document: Value = serde_json::from_slice(&cut).unwrap();
    assert_eq!(
        document["version"], 3,
        "older builds must refuse this version"
    );
    let receiver = stand_in::fixture();
    let native = source.host.only();
    receiver.host.sessions.lock().unwrap().insert(
        native.clone(),
        stand_in::StandInSession {
            native: native.clone(),
            rows: rows.clone(),
            ..Default::default()
        },
    );
    receiver
        .host
        .keys
        .lock()
        .unwrap()
        .insert(reference.clone(), native);
    let admitted = source.runner.session(&reference).unwrap().unwrap();
    receiver
        .store
        .with_conn_fenced(|tx| {
            runner_snapshot::apply(tx, &cut).unwrap();
            tx.execute(
                "INSERT INTO harness_runner_session VALUES (?1,?2,100)",
                rusqlite::params![reference, serde_json::to_string(&admitted).unwrap()],
            )?;
            assert!(runner_snapshot::take_pending(tx, &reference).unwrap());
            assert_eq!(
                tx.query_row("SELECT COUNT(*) FROM harness_delivery", [], |row| row
                    .get::<_, i64>(0))?,
                0
            );
            Ok(())
        })
        .unwrap();
    crate::runner_tests::runner_tests_body_reads::serve_messages(&receiver).await;
    receiver
        .runner
        .store
        .read(&reference, |tx| {
            let accepted: Vec<SendRecord> = tx.tool_result_sends()?;
            assert!(!tx.has_unsettled_sends()?);
            assert_eq!(
                serde_json::to_vec(&accepted).unwrap(),
                serde_json::to_vec(&sends).unwrap()
            );
            Ok(())
        })
        .unwrap();

    let render = |f: &stand_in::Fixture| {
        serde_json::to_vec(
            &f.runner
                .request_ride_plan(&reference)
                .unwrap()
                .unwrap()
                .items,
        )
        .unwrap()
    };
    let rendered = render(&source);
    for text in ["Clock note legacy", "Clock note current"] {
        assert!(std::str::from_utf8(&rendered).unwrap().contains(text));
    }
    assert_eq!(render(&receiver), rendered);
    let read_notices = |f: &stand_in::Fixture, row: &Value| {
        let session = f.runner.session(&reference).unwrap().unwrap();
        f.runner.notices_on(&reference, &session, 0, row).unwrap()
    };
    for (mid, text) in [
        ("tool-early", "Clock note legacy"),
        ("tool-late", "Clock note current"),
    ] {
        let row = rows.iter().find(|row| row["id"] == mid).unwrap();
        let expected = read_notices(&source, row);
        assert_eq!(expected.len(), 1);
        assert_eq!(expected[0].text, text);
        assert_eq!(
            serde_json::to_vec(&read_notices(&receiver, row)).unwrap(),
            serde_json::to_vec(&expected).unwrap()
        );
    }
    let (read, entries) = served(&receiver, &owner, &reference, &rows).await;
    let (source_read, source_entries) = served(&source, &owner, &reference, &rows).await;
    assert_eq!(messages(&read), messages(&source_read));
    assert_eq!(entries, source_entries);
    assert!(
        read.contains("Clock note current"),
        "missing notice: {read}"
    );
    for text in ["Clock note legacy", "Clock note current"] {
        assert!(std::str::from_utf8(&entries).unwrap().contains(text));
    }
    source
        .store
        .with_conn_fenced(|tx| {
            runner_snapshot::reopen(tx, &cut).unwrap();
            Ok(())
        })
        .unwrap();
    assert_eq!(
        render(&source),
        rendered,
        "an exact return must not erase the rides"
    );
    if let Some(dir) = std::env::var_os("THALAMUS_MOVED_RIDE_SAMPLES") {
        let dir = std::path::PathBuf::from(dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("compaction-entries.json"), &entries).unwrap();
        std::fs::write(dir.join("session-read.json"), read.as_bytes()).unwrap();
    }
}
