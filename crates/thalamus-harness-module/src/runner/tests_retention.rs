//! Permanent deletion removes every session-owned conversation copy and retries failures.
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
fn sent(outcome: StepOutcome) -> Vec<Edit> {
    let StepOutcome::Send(rendered) = outcome else {
        panic!("step was refused: {outcome:?}")
    };
    rendered.edits
}

fn mirror(h: &Hosted) -> (crate::bridge::shim::Journal, String) {
    use crate::bridge::shim::{Ingest, Journal};
    let session = h.f.runner.session(&h.session_ref()).unwrap().unwrap();
    let native = session.host.unwrap().native_id.0;
    let journal = Journal::open(h.f.store.clone()).unwrap();
    journal
        .ingest(
            &native,
            false,
            (None, None),
            &[Ingest {
                mid: "private_mirror".into(),
                digest: "b".repeat(64),
                body: "PRIVATE_MIRROR_BODY".into(),
            }],
        )
        .unwrap();
    (journal, native)
}

fn tag(h: &Hosted) -> thalamus_runner_core::Tag {
    h.compaction()
        .ledger()
        .message_rows(&h.session_ref(), parent(h).as_str().unwrap())
        .unwrap()[0]
        .tag
}

fn assert_tag_erased(h: &Hosted, tag: thalamus_runner_core::Tag) {
    assert!(matches!(
        h.compaction().ledger().resolve(&h.session_ref(), tag, None),
        Err(thalamus_runner_core::TagError::UnknownTag { .. })
    ));
}

fn view_bodies(h: &Hosted) -> Vec<String> {
    h.f.store
        .with_read(|conn| {
            let mut stmt =
                conn.prepare("SELECT view FROM runner_compaction_view WHERE session=?1")?;
            let rows = stmt.query_map([h.session_ref()], |r| r.get(0))?;
            rows.collect()
        })
        .unwrap()
}

#[tokio::test]
async fn expiry_retries_failed_compaction_transaction_after_host_deleted() {
    let mut h = hosted();
    h.admit().await;
    h.read().await;
    let tag = tag(&h);
    assert_eq!(
        h.compaction()
            .ledger()
            .resolve(&h.session_ref(), tag, None)
            .unwrap()
            .text,
        "hello there"
    );
    sql(&h, "CREATE TRIGGER fail_cleanup BEFORE DELETE ON runner_tag_part BEGIN SELECT RAISE(ABORT,'busy ledger'); END;");
    let session = h.f.runner.session(&h.session_ref()).unwrap().unwrap();
    h.f.runner.expire(&h.session_ref(), session).await.unwrap();
    assert!(h.f.host.session(|s| s.deleted && s.rows.is_empty()));
    assert_eq!(
        h.compaction()
            .ledger()
            .resolve(&h.session_ref(), tag, None)
            .unwrap()
            .text,
        "hello there"
    );
    sql(&h, "DROP TRIGGER fail_cleanup");
    h.restart();
    h.f.runner.sweep().await;
    assert_tag_erased(&h, tag);
    let session = h.f.runner.session(&h.session_ref()).unwrap().unwrap();
    assert!(h
        .f
        .runner
        .cleanup_complete(&h.session_ref(), &session.lineage)
        .unwrap());
}

#[tokio::test]
async fn expiry_retries_failed_shim_transaction_after_host_deleted() {
    let mut h = hosted();
    h.admit().await;
    h.read().await;
    let (journal, native) = mirror(&h);
    sql(&h, "CREATE TRIGGER fail_cleanup BEFORE DELETE ON harness_shim_message BEGIN SELECT RAISE(ABORT,'busy shim'); END;");
    let session = h.f.runner.session(&h.session_ref()).unwrap().unwrap();
    h.f.runner.expire(&h.session_ref(), session).await.unwrap();
    assert!(h.f.host.session(|s| s.deleted && s.rows.is_empty()));
    assert_eq!(
        journal.history(&native).unwrap()[0].1,
        "PRIVATE_MIRROR_BODY"
    );
    sql(&h, "DROP TRIGGER fail_cleanup");
    h.restart();
    h.f.runner.sweep().await;
    assert!(journal.history(&native).unwrap().is_empty());
    assert_eq!(journal.cursor(&native).unwrap().seq, 0);
}

#[tokio::test]
async fn expiry_retries_native_deletion_from_tombstone() {
    let mut h = hosted();
    h.admit().await;
    h.read().await;
    let tag = tag(&h);
    let (journal, native) = mirror(&h);
    *h.f.host.fail_next_delete.lock().unwrap() = true;
    let session = h.f.runner.session(&h.session_ref()).unwrap().unwrap();
    h.f.runner.expire(&h.session_ref(), session).await.unwrap();
    assert!(h
        .f
        .host
        .session(|s| !s.deleted && s.rows.iter().any(|r| r.contains("hello there"))));
    assert_tag_erased(&h, tag);
    assert!(journal.history(&native).unwrap().is_empty());
    h.restart();
    h.f.runner.sweep().await;
    assert!(h.f.host.session(|s| s.deleted && s.rows.is_empty()));
}

#[tokio::test]
async fn cleanup_replays_each_component_after_receipt_commit_failure() {
    for component in ["compaction", "shim", "host"] {
        let mut h = hosted();
        h.admit().await;
        h.read().await;
        let tag = tag(&h);
        let (journal, native) = mirror(&h);
        sql(&h, &format!("CREATE TRIGGER fail_receipt BEFORE UPDATE ON harness_runner_cleanup WHEN NEW.{component}=0 BEGIN SELECT RAISE(ABORT,'lost cleanup receipt'); END;"));
        let session = h.f.runner.session(&h.session_ref()).unwrap().unwrap();
        assert!(h.f.runner.expire(&h.session_ref(), session).await.is_err());
        // The component did erase its body; only its durable receipt was lost.
        match component {
            "compaction" => assert_tag_erased(&h, tag),
            "shim" => assert!(journal.history(&native).unwrap().is_empty()),
            "host" => assert!(h.f.host.session(|s| s.rows.is_empty())),
            _ => unreachable!(),
        }
        sql(&h, "DROP TRIGGER fail_receipt");
        h.restart();
        h.f.runner.sweep().await;
        let session = h.f.runner.session(&h.session_ref()).unwrap().unwrap();
        assert!(h
            .f
            .runner
            .cleanup_complete(&h.session_ref(), &session.lineage)
            .unwrap());
        assert_tag_erased(&h, tag);
        assert!(journal.history(&native).unwrap().is_empty());
        assert!(h.f.host.session(|s| s.rows.is_empty()));
    }
}

#[tokio::test]
async fn retired_engine_cannot_resurrect_view_bodies_even_after_readmission() {
    use crate::compaction::{contract::notice::ViewReady, opencode};
    let h = hosted();
    h.admit().await;
    let view = h.summary_view(71, 1, false).await;
    let session = h.f.runner.session(&h.session_ref()).unwrap().unwrap();
    let entries: Vec<_> =
        h.f.history()
            .iter()
            .enumerate()
            .map(|(i, raw)| (i as u64, serde_json::from_str(raw).unwrap()))
            .collect();
    let transcript = opencode::transcript(&entries);
    let engine = h.compaction().engine(&h.session_ref()).unwrap();
    h.f.runner
        .expire(&h.session_ref(), session.clone())
        .await
        .unwrap();
    let late = engine.intake(
        &ViewReady::for_view(&view),
        &view,
        &session.lineage,
        &transcript,
        0,
    );
    let bodies = view_bodies(&h);
    assert!(
        !bodies.iter().any(|b| b.contains("summary v71")),
        "late view was resurrected: {bodies:?}"
    );
    assert!(late.is_err());
    h.f.runner.sweep().await;
    // Sending again on the same binding must not let the engine opened before
    // expiry write into the newly admitted session.
    h.f.call(&owner(), "session.send", send("fresh body", "fresh"))
        .await
        .unwrap();
    assert!(engine
        .intake(
            &ViewReady::for_view(&view),
            &view,
            &session.lineage,
            &transcript,
            0
        )
        .is_err());
    let bodies = view_bodies(&h);
    assert!(
        !bodies.iter().any(|b| b.contains("summary v71")),
        "late view was resurrected: {bodies:?}"
    );
}

#[tokio::test]
async fn retired_shim_and_runner_writers_cannot_resurrect_bodies() {
    use crate::bridge::shim::Ingest;
    let h = hosted();
    h.admit().await;
    h.read().await;
    let (journal, native) = mirror(&h);
    let session = h.f.runner.session(&h.session_ref()).unwrap().unwrap();
    h.f.runner
        .expire(&h.session_ref(), session.clone())
        .await
        .unwrap();
    assert!(journal
        .ingest(
            &native,
            true,
            (None, None),
            &[Ingest {
                mid: "late".into(),
                digest: "c".repeat(64),
                body: "LATE_BODY".into()
            }]
        )
        .is_err());
    assert!(h
        .f
        .runner
        .store
        .write(&h.session_ref(), |tx| tx.put_session(&session, 99))
        .is_err());
    assert!(journal.history(&native).unwrap().is_empty());
    assert!(h.f.all_history().is_empty());
    assert_eq!(
        h.f.call(&owner(), "session.read", json!({}))
            .await
            .unwrap_err()
            .code,
        "expired"
    );
    h.f.call(
        &owner(),
        "session.send",
        send("fresh lifetime", "fresh-lifetime"),
    )
    .await
    .unwrap();
    assert!(
        h.f.runner
            .store
            .write(&h.session_ref(), |tx| tx.create_lineage(&session.lineage))
            .is_err(),
        "retired entry catalog was resurrected after readmission"
    );
    assert!(
        h.f.runner
            .store
            .write(&h.session_ref(), |tx| tx.put_landing_intent(
                "stale",
                &json!({"lineage":session.lineage,"body":"retired landing payload"})
            ))
            .is_err(),
        "retired landing intent was resurrected after readmission"
    );
}

#[tokio::test]
async fn harness_delete_erases_module_and_native_conversation_copies() {
    let h = hosted();
    h.admit().await;
    h.read().await;
    let tag = tag(&h);
    let (journal, native) = mirror(&h);
    let descriptor_records = || {
        h.f.store
            .with_conn(|c| {
                let mut query =
                    c.prepare("SELECT base FROM harness_runner_entry_media WHERE session_ref=?1")?;
                let rows = query
                    .query_map([h.session_ref()], |r| r.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<String>>>();
                rows
            })
            .unwrap()
    };
    assert!(
        descriptor_records()
            .iter()
            .any(|base| base.contains("hello there")),
        "the fixture stores no descriptor records"
    );
    assert_eq!(
        h.f.call(&owner(), "harness.delete", json!({}))
            .await
            .unwrap(),
        json!({"ok":true})
    );
    let session = h.f.runner.session(&h.session_ref()).unwrap().unwrap();
    assert!(
        !h.f.all_history()
            .iter()
            .any(|raw| raw.contains("hello there") || raw.contains("general kenobi")),
        "explicit deletion retained transcript bodies: {:?}",
        h.f.all_history()
    );
    assert!(!serde_json::to_string(&session)
        .unwrap()
        .contains("memory head"));
    assert_tag_erased(&h, tag);
    assert_eq!(
        descriptor_records(),
        Vec::<String>::new(),
        "explicit deletion retained descriptor records"
    );
    assert!(journal.history(&native).unwrap().is_empty());
    assert!(h.f.host.session(|s| s.rows.is_empty()));
    assert_landing_and_setup_erased(true).await;
}

#[tokio::test]
async fn harness_delete_keeps_boolean_reply_when_cleanup_receipt_fails() {
    let h = hosted();
    h.admit().await;
    h.read().await;
    let (journal, native) = mirror(&h);
    sql(&h, "CREATE TRIGGER fail_receipt BEFORE UPDATE ON harness_runner_cleanup WHEN NEW.shim=0 BEGIN SELECT RAISE(ABORT,'lost cleanup receipt'); END;");
    assert_eq!(
        h.f.call(&owner(), "harness.delete", json!({}))
            .await
            .unwrap(),
        json!({"ok": false})
    );
    assert!(journal.history(&native).unwrap().is_empty());
    sql(&h, "DROP TRIGGER fail_receipt");
    h.f.runner.sweep().await;
    assert_eq!(
        h.f.call(&owner(), "harness.delete", json!({}))
            .await
            .unwrap(),
        json!({"ok": true})
    );
    assert!(h.f.host.session(|s| s.rows.is_empty()));
}

#[tokio::test]
async fn expiry_retries_compaction_erasure_after_a_busy_engine() {
    let mut h = hosted();
    h.admit().await;
    h.read().await;
    let key = h.session_ref();
    let engine = h.compaction().engine(&key).unwrap();
    let mid = parent(&h).as_str().unwrap().to_owned();
    let before = h.compaction().ledger().message_rows(&key, &mid).unwrap();
    assert!(!before.is_empty());
    let tag = before[0].tag;
    assert_eq!(
        h.compaction()
            .ledger()
            .resolve(&key, tag, None)
            .unwrap()
            .text,
        "hello there"
    );
    let session = h.f.runner.session(&key).unwrap().unwrap();
    // Holding the engine makes expiry hit the real busy-engine erase failure path.
    h.f.runner.expire(&key, session).await.unwrap();
    drop(engine);
    h.restart();
    h.f.runner.sweep().await;
    let content = h.compaction().ledger().resolve(&key, tag, None);
    assert!(
        matches!(
            content,
            Err(thalamus_runner_core::TagError::UnknownTag { .. })
        ),
        "expired tag content survived restart and sweep: {content:?}"
    );
}

#[tokio::test]
async fn expiry_erases_landing_and_setup_payloads() {
    assert_landing_and_setup_erased(false).await;
}

async fn assert_landing_and_setup_erased(explicit: bool) {
    let h = hosted();
    h.admit().await;
    h.f.call(&owner(), "session.send", send("new turn", "second"))
        .await
        .unwrap();
    let mut running = json!({"info":{"id":"landing_carrier","role":"assistant","parentID":parent(&h),"time":{"created":5}},
        "parts":[{"id":"landing_tool","type":"tool","callID":"landing_call","tool":"read","state":{"status":"running","input":{}}}]});
    h.f.host.push_raw(&running.to_string());
    let reply =
        h.f.call(
            &owner(),
            "session.send",
            json!({"send_id":"landed","prompt":"PRIVATE_LANDED_BODY","delivery":["tool_result"]}),
        )
        .await
        .unwrap();
    assert_eq!(reply["state"], "pending");
    running["info"]["finish"] = json!("tool-calls");
    running["info"]["time"]["completed"] = json!(6);
    running["parts"][0]["state"]["status"] = json!("completed");
    running["parts"][0]["state"]["output"] = json!("result");
    let id = h.f.host.only();
    h.f.host.sessions.lock().unwrap().get_mut(&id).unwrap().rows[3] = running.to_string();
    let edits = sent(h.step().await);
    assert!(
        edits.iter().any(
            |e| matches!(e, Edit::Append { text, field: Field::Output, .. }
        if text.contains("PRIVATE_LANDED_BODY"))
        ),
        "send never landed: {edits:?}"
    );
    let key = h.session_ref();
    let sends: Vec<SendRecord> = h.f.runner.store.read(&key, |tx| tx.sends()).unwrap();
    assert!(serde_json::to_string(&sends)
        .unwrap()
        .contains("PRIVATE_LANDED_BODY"));
    let mut session = h.f.runner.session(&key).unwrap().unwrap();
    session.launch.variant = Some("PRIVATE_CONFIG".into());
    session
        .baseline
        .session_capabilities
        .insert("text".into(), json!("PRIVATE_CONFIG"));
    session
        .compaction
        .as_mut()
        .unwrap()
        .item
        .params
        .insert("text".into(), json!("PRIVATE_CONFIG"));
    session
        .compaction
        .as_mut()
        .unwrap()
        .item
        .composition
        .insert("text".into(), json!("PRIVATE_CONFIG"));
    h.f.runner
        .store
        .write(&key, |tx| {
            tx.put_session(&session, 10)?;
            tx.put_adopt(
                "adopt_payload",
                &json!({"request":{"plan":"PRIVATE_ADOPTION"}}),
            )?;
            tx.event(json!({"error":"PRIVATE_EVENT"}));
            Ok(())
        })
        .unwrap();
    if explicit {
        assert_eq!(
            h.f.call(&owner(), "harness.delete", json!({}))
                .await
                .unwrap(),
            json!({"ok":true})
        );
    } else {
        h.f.runner.expire(&key, session).await.unwrap();
    }
    let session = h.f.runner.session(&key).unwrap().unwrap();
    assert!(!serde_json::to_string(&session)
        .unwrap()
        .contains("PRIVATE_CONFIG"));
    let adoption: Option<Value> =
        h.f.runner
            .store
            .read(&key, |tx| tx.adopt("adopt_payload"))
            .unwrap();
    assert!(
        adoption.is_none(),
        "adoption retained a plan body: {adoption:?}"
    );
    let events: Vec<String> =
        h.f.store
            .with_read(|conn| {
                let mut stmt =
                    conn.prepare("SELECT event FROM harness_runner_event WHERE session_ref=?1")?;
                let rows = stmt.query_map([&key], |r| r.get(0))?;
                rows.collect()
            })
            .unwrap();
    assert!(!events.iter().any(|e| e.contains("PRIVATE_EVENT")));
    assert!(
        h.f.all_history().is_empty(),
        "primary transcript was not erased"
    );
    let sends: Vec<SendRecord> = h.f.runner.store.read(&key, |tx| tx.sends()).unwrap();
    let landings: Vec<_> = sends
        .iter()
        .filter_map(|send| send.ordered.as_ref()?.tool_result.as_ref())
        .collect();
    let entry_left = landings
        .iter()
        .any(|landing| landing.entry.contains("PRIVATE_LANDED_BODY"));
    let rendered_left = landings
        .iter()
        .any(|landing| landing.rendered.contains("PRIVATE_LANDED_BODY"));
    let setup_left = serde_json::to_string(&session.compaction)
        .unwrap()
        .contains("memory head");
    assert!(!entry_left && !rendered_left && !setup_left,
        "expired content remains: landing.entry={entry_left}, landing.rendered={rendered_left}, Setup.initial={setup_left}");
}

#[tokio::test]
async fn expiry_erases_shim_journal_bodies() {
    use crate::bridge::shim::{Ingest, Journal};
    let h = hosted();
    h.admit().await;
    h.read().await;
    let key = h.session_ref();
    let session = h.f.runner.session(&key).unwrap().unwrap();
    let native = session.host.as_ref().unwrap().native_id.0.clone();
    let journal = Journal::open(h.f.store.clone()).unwrap();
    let body = json!({"info":{"id":"mirror_message","role":"user"},"parts":[{"type":"text","text":"PRIVATE_SHIM_BODY"}]}).to_string();
    journal
        .ingest(
            &native,
            false,
            (None, None),
            &[Ingest {
                mid: "mirror_message".into(),
                digest: "a".repeat(64),
                body,
            }],
        )
        .unwrap();
    assert_eq!(journal.history(&native).unwrap().len(), 1);
    h.f.runner.expire(&key, session).await.unwrap();
    h.f.runner.sweep().await;
    let remaining = Journal::open(h.f.store.clone())
        .unwrap()
        .history(&native)
        .unwrap();
    assert!(
        remaining.is_empty(),
        "expired shim journal body remains: {remaining:?}"
    );
}
