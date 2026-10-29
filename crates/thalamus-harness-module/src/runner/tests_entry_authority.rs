use super::super::store::entries::{take_visits, EntryInput, SourceCheckpoint};
use super::*;

fn seed(f: &Fixture, count: usize, mirror_host: bool) {
    let key = owner().session_ref().unwrap();
    let session = f.runner.session(&key).unwrap().unwrap();
    f.runner.store.write(&key, |tx| {
        let start = tx.entry_catalog(&session.lineage)?.entry_count as usize;
        let mut rows = Vec::with_capacity(100);
        for ordinal in start..count {
            let mid = format!("seed-{ordinal}");
            let text = "x".repeat(match ordinal % 100 {
                0..=59 => 512,
                60..=89 => 4096,
                90..=98 => 32768,
                _ => 600_000,
            });
            let raw = json!({"info":{"id":mid,"role":"assistant","time":{"created":ordinal,"completed":ordinal},"finish":"stop"},"parts":[{"id":format!("part-{ordinal}"),"type":"text","text":text}]}).to_string();
            rows.push((ordinal, mid, raw));
            if rows.len() < 100 && ordinal + 1 < count { continue; }
            let inputs: Vec<_> = rows.iter().map(|(ordinal, mid, raw)| EntryInput {
                mid,raw,written_at:*ordinal as u64,role:"assistant",parent_mid:None,
                origin:"host",host_semantic_digest:"seed",entry_digest:"seed",run_id:None,
                delivered_as:None,anchor_mid:None,tag_rendered:false,
            }).collect();
            tx.append_entries(&session.lineage, &inputs, SourceCheckpoint::default())?;
            if mirror_host { for (_, _, raw) in &rows { f.host.push_raw(raw); } }
            rows.clear();
        }
        assert_eq!(tx.entry_catalog(&session.lineage)?.entry_count as usize, count);
        Ok(())
    }).unwrap();
}

#[tokio::test]
async fn admission_does_not_materialize_entry_bodies() {
    let f = fixture();
    f.call(&owner(), "session.send", send("hello", "first"))
        .await
        .unwrap();
    seed(&f, 20_000, false);
    take_visits();
    f.runner
        .admit_session(&owner(), "session.baseline")
        .unwrap();
    let visits = take_visits();
    assert_eq!(
        visits.body_rows, 0,
        "admission materialized transcript bodies: {visits:?}"
    );
    assert_eq!(visits.written_rows, 0);
}

#[tokio::test]
async fn metadata_only_baseline_send_status_and_system_context_do_not_visit_bodies() {
    let f = fixture();
    let first = f
        .call(&owner(), "session.send", send("hello", "first"))
        .await
        .unwrap();
    seed(&f, 20_000, false);
    let key = owner().session_ref().unwrap();
    let session = f.runner.session(&key).unwrap().unwrap();
    let native = session.host.as_ref().unwrap().native_id.0.clone();
    f.runner
        .store
        .compose_system(&key, &native, "p/m", "Native header")
        .unwrap();
    take_visits();
    let baseline = f
        .call(&owner(), "session.baseline", json!({}))
        .await
        .unwrap();
    assert_eq!(baseline["state"], "ready");
    let status = f
        .call(&owner(), "send.status", json!({"send_id":"first"}))
        .await
        .unwrap();
    assert_eq!(status["run_id"], first["run_id"]);
    assert!(f
        .runner
        .store
        .compose_system(&key, &native, "p/m", "Changed header")
        .unwrap()
        .contains("Native header"));
    let visits = take_visits();
    assert_eq!(
        visits.body_rows, 0,
        "metadata load materialized transcript bodies: {visits:?}"
    );
    assert_eq!(
        visits.written_rows, 0,
        "metadata load rewrote transcript bodies: {visits:?}"
    );
    eprintln!("ENTRY_COST metadata rows=20000 {visits:?}");
    let persisted: Value = f
        .runner
        .store
        .read(&key, |tx| tx.session())
        .unwrap()
        .unwrap();
    for field in ["history", "written_at", "observed_rows", "crash_edits"] {
        assert!(
            persisted.get(field).is_none(),
            "legacy field persisted: {field}"
        );
    }
}

#[tokio::test]
async fn computed_producer_bit_tracks_writer_not_current_plan() {
    let f = fixture();
    let first = f
        .call(
            &owner(),
            "session.send",
            send("writer without tags", "first"),
        )
        .await
        .unwrap();
    let key = owner().session_ref().unwrap();
    f.runner
        .store
        .write(&key, |tx| {
            let mut session: SessionRecord = tx.session()?.unwrap();
            session.render_tags = true;
            tx.put_session(&session, f.runner.now())
        })
        .unwrap();
    f.host
        .answer(&f.host.only(), "late answer from the first run", None);
    let page = f.call(&owner(), "session.read", json!({})).await.unwrap();
    assert_eq!(page["messages"].as_array().unwrap().len(), 2);
    let session = f.runner.session(&key).unwrap().unwrap();
    let entries = f
        .runner
        .store
        .snapshot(&key, |tx| tx.full_entry_snapshot(&session.lineage))
        .unwrap()
        .entries;
    assert!(
        entries.iter().all(|e| !e.tag_rendered),
        "old writer inherited current plan: {entries:?}"
    );
    assert!(entries
        .iter()
        .all(|e| e.run_id.as_deref() == first["run_id"].as_str()));
    let second = f
        .call(&owner(), "session.send", send("tagged writer", "second"))
        .await
        .unwrap();
    f.runner
        .store
        .write(&key, |tx| {
            let mut session: SessionRecord = tx.session()?.unwrap();
            session.render_tags = false;
            tx.put_session(&session, f.runner.now())
        })
        .unwrap();
    f.host.answer(&f.host.only(), "late tagged answer", None);
    f.call(&owner(), "session.read", json!({})).await.unwrap();
    let mut f = f;
    f.restart();
    let entries = f
        .runner
        .store
        .snapshot(&key, |tx| tx.full_entry_snapshot(&session.lineage))
        .unwrap()
        .entries;
    let written: Vec<_> = entries
        .iter()
        .filter(|e| e.run_id.as_deref() == second["run_id"].as_str())
        .collect();
    assert_eq!(written.len(), 2);
    assert!(
        written.iter().all(|e| e.tag_rendered),
        "tagged writer inherited later untagged plan"
    );
}

#[tokio::test]
async fn image_above_frame_stores_whole_and_paging_continues_after_it() {
    let f = fixture();
    f.call(&owner(), "session.send", send("hello", "first"))
        .await
        .unwrap();
    let image = json!({"info":{"id":"large-image","role":"user","time":{"created":2}},"parts":[{"id":"image","type":"file","mime":"image/png","url":format!("data:image/png;base64,{}","a".repeat(6*1024*1024))}]});
    f.host.push_raw(&image.to_string());
    f.host.answer(&f.host.only(), "small after image", None);
    let later = f
        .call(&owner(), "session.read", json!({"from_ordinal":2}))
        .await
        .unwrap();
    assert_eq!(later["messages"].as_array().unwrap().len(), 1);
    assert_eq!(later["messages"][0]["ordinal"], 2);
    let key = owner().session_ref().unwrap();
    let session = f.runner.session(&key).unwrap().unwrap();
    assert_eq!(
        f.runner
            .store
            .read(&key, |tx| tx.entry_catalog(&session.lineage))
            .unwrap()
            .entry_count,
        3
    );
    let stored = f
        .runner
        .store
        .read(&key, |tx| tx.entry_by_mid(&session.lineage, "large-image"))
        .unwrap()
        .unwrap();
    assert_eq!(stored.raw, image.to_string());
    let prefix = f
        .call(
            &owner(),
            "session.read",
            json!({"from_ordinal":0,"media":"blocks"}),
        )
        .await
        .unwrap();
    assert_eq!(prefix["messages"].as_array().unwrap().len(), 1);
    assert_eq!(prefix["next_from_ordinal"], 1);
    take_visits();
    let error = f
        .call(
            &owner(),
            "session.read",
            json!({"from_ordinal":1,"limit":1,"media":"blocks"}),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "reply_too_large");
    assert_eq!(
        error.detail.unwrap()["subject"],
        json!({"kind":"message","session":key,"ordinal":1})
    );
}

#[tokio::test]
async fn ingestion_failure_never_serves_an_empty_or_stale_page() {
    let f = fixture();
    let first = f
        .call(&owner(), "session.send", send("hello", "first"))
        .await
        .unwrap();
    f.host.answer(&f.host.only(), "must not disappear", None);
    f.store.with_conn(|conn| conn.execute_batch("CREATE TRIGGER reject_entry BEFORE INSERT ON harness_runner_entry BEGIN SELECT RAISE(ABORT,'entry_storage_too_large: injected storage refusal'); END;")).unwrap();
    for (method, params) in [
        ("session.read", json!({})),
        ("run.status", json!({"run_id":first["run_id"]})),
        ("run.tool_calls", json!({"run_id":first["run_id"]})),
    ] {
        assert_eq!(
            f.call(&owner(), method, params).await.unwrap_err().code,
            "entry_storage_too_large"
        );
    }
    f.store
        .with_conn(|conn| conn.execute_batch("DROP TRIGGER reject_entry"))
        .unwrap();
    let page = f.call(&owner(), "session.read", json!({})).await.unwrap();
    assert_eq!(page["messages"].as_array().unwrap().len(), 2);
    assert_eq!(
        page["messages"][1]["message"]["parts"][0]["text"],
        "must not disappear"
    );
}

#[tokio::test]
async fn entry_above_storage_cap_fences_the_session_by_name() {
    let f = fixture();
    f.call(&owner(), "session.send", send("hello", "first"))
        .await
        .unwrap();
    let raw = format!("{{\"info\":{{\"id\":\"oversized\",\"role\":\"assistant\",\"time\":{{\"completed\":1}}}},\"parts\":[{{\"id\":\"oversized-text\",\"type\":\"text\",\"text\":\"{}\"}}]}}", "x".repeat(super::super::store::entries::MAX_ENTRY_BYTES));
    f.host.push_raw(&raw);
    drop(raw);
    let error = f
        .call(&owner(), "session.read", json!({}))
        .await
        .unwrap_err();
    assert_eq!(error.code, "entry_storage_too_large");
    let key = owner().session_ref().unwrap();
    let session = f.runner.session(&key).unwrap().unwrap();
    assert_eq!(
        f.runner
            .store
            .read(&key, |tx| tx.entry_catalog(&session.lineage))
            .unwrap()
            .entry_count,
        1
    );
}

#[tokio::test]
async fn entry_cost_snapshot_residuals_at_20000() {
    use crate::compaction::service::StepOutcome;
    let h = super::compaction_tests::hosted();
    h.admit().await;
    h.read().await;
    seed(&h.f, 20_000, true);
    h.f.observe(&h.session_ref()).await;
    h.compaction()
        .limits(&h.session_ref(), Some(1_000_000_000), Some(4096));
    assert!(matches!(h.step().await, StepOutcome::Send(_)));
    take_visits();
    let page =
        h.f.call(
            &owner(),
            "session.read",
            json!({"from_ordinal":100,"limit":100,"max_bytes":4_000_000}),
        )
        .await
        .unwrap();
    assert_eq!(page["messages"].as_array().unwrap().len(), 100);
    assert_eq!(page["messages"][0]["mid"], "seed-100");
    assert_eq!(page["messages"][99]["mid"], "seed-199");
    assert_eq!(page["next_from_ordinal"], 200);
    let reads = take_visits();
    assert_eq!(reads.written_rows, 0);
    eprintln!("ENTRY_COST read100 rows=20000 {reads:?}");
    let StepOutcome::Send(_) = h.step().await else {
        panic!("warm step refused");
    };
    let steps = take_visits();
    assert_eq!(steps.written_rows, 0);
    eprintln!("ENTRY_COST step rows=20000 {steps:?}");
    let numbered = h.f.call(&owner(),"session.read",json!({"lineage_id":page["lineage_id"],"from_ordinal":19999,"limit":1,"max_bytes":4_000_000})).await.unwrap();
    assert_eq!(numbered["messages"][0]["mid"], "seed-19999");
    assert!(numbered["messages"][0]["tags"][0]["tag"].is_string());
    take_visits();
    h.f.host.push_raw(&json!({"info":{"id":"cost-new","role":"assistant","time":{"created":20001,"completed":20001},"finish":"stop"},"parts":[{"id":"cost-new-part","type":"text","text":"new entry"}]}).to_string());
    h.f.observe(&h.session_ref()).await;
    let writes = take_visits();
    let session = h.f.runner.session(&h.session_ref()).unwrap().unwrap();
    let catalog =
        h.f.runner
            .store
            .read(&h.session_ref(), |tx| tx.entry_catalog(&session.lineage))
            .unwrap();
    assert_eq!(catalog.entry_count, 20001);
    assert_eq!(catalog.last_mid.as_deref(), Some("cost-new"));
    assert_eq!(
        writes.written_rows, 1,
        "append rewrote old bodies: {writes:?}"
    );
    eprintln!("ENTRY_COST append rows=20000 {writes:?}");
    h.f.observe(&h.session_ref()).await;
    assert_eq!(
        take_visits().written_rows,
        0,
        "replay duplicated entry writes"
    );
}

#[tokio::test]
async fn lineage_transition_reopens_with_prefix_tags_and_reclaims_old_bodies() {
    // The new lineage's numbers cannot be exposed, so the transition stays pending.
    let mut h = super::compaction_tests::hosted();
    h.admit().await;
    let before = h.read().await;
    let old_lineage = before["lineage_id"].as_str().unwrap().to_owned();
    {
        let mut hosts = h.f.host.sessions.lock().unwrap();
        let host = hosts.values_mut().next().unwrap();
        let mut row: Value = serde_json::from_str(&host.rows[1]).unwrap();
        row["parts"][0]["text"] = json!("replacement assistant text");
        // One more counted part, so the new lineage exposes a higher number.
        row["parts"]
            .as_array_mut()
            .unwrap()
            .push(json!({"id":"prt_extra","type":"text","text":"added"}));
        host.rows[1] = row.to_string();
    }
    h.f.store.with_conn(|conn|conn.execute_batch("CREATE TRIGGER fail_transition_tags BEFORE UPDATE ON runner_tag_session BEGIN SELECT RAISE(ABORT,'tag catchup cut'); END;")).unwrap();
    assert_eq!(
        h.f.call(&owner(), "session.read", json!({}))
            .await
            .unwrap_err()
            .code,
        "transient"
    );
    let session = h.f.runner.session(&h.session_ref()).unwrap().unwrap();
    assert_ne!(session.lineage, old_lineage);
    let pending =
        h.f.runner
            .store
            .read(&h.session_ref(), |tx| {
                tx.pending_transition(&session.lineage)
            })
            .unwrap();
    assert_eq!(pending.as_deref(), Some(old_lineage.as_str()));
    assert_eq!(
        h.f.runner
            .store
            .snapshot(&h.session_ref(), |tx| tx.full_entry_snapshot(&old_lineage))
            .unwrap()
            .entries
            .len(),
        2
    );
    h.f.store
        .with_conn(|conn| conn.execute_batch("DROP TRIGGER fail_transition_tags"))
        .unwrap();
    h.restart();
    let page = h.read().await;
    assert_eq!(page["messages"][0]["tags"], before["messages"][0]["tags"]);
    assert_eq!(
        page["messages"][1]["message"]["parts"][0]["text"],
        "replacement assistant text"
    );
    assert!(h
        .f
        .runner
        .store
        .read(&h.session_ref(), |tx| tx
            .pending_transition(&session.lineage))
        .unwrap()
        .is_none());
    let rows: u64 =
        h.f.store
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT COUNT(*) FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2",
                    rusqlite::params![h.session_ref(), old_lineage],
                    |r| r.get(0),
                )
            })
            .unwrap();
    assert_eq!(rows, 0, "completed transition retained old bodies");
}
