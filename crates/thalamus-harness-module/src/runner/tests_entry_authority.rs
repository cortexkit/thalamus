use super::super::store::entries::{take_visits, EntryInput, SourceCheckpoint};
use super::*;

fn seed(f: &Fixture, count: usize, mirror_host: bool) {
    let key = owner().session_ref().unwrap();
    let session = f.runner.session(&key).unwrap().unwrap();
    f.runner.store.write(&key, |tx| {
        let start = tx.entry_catalog(&session.lineage)?.end as usize;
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
        assert_eq!(tx.entry_catalog(&session.lineage)?.end as usize, count);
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
        .call(&owner(), "session.read", json!({"from_ordinal":3}))
        .await
        .unwrap();
    assert_eq!(later["messages"].as_array().unwrap().len(), 1);
    assert_eq!(later["messages"][0]["ordinal"], 3);
    let key = owner().session_ref().unwrap();
    let session = f.runner.session(&key).unwrap().unwrap();
    assert_eq!(
        f.runner
            .store
            .read(&key, |tx| tx.entry_catalog(&session.lineage))
            .unwrap()
            .end,
        4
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
    assert_eq!(prefix["next_from_ordinal"], 2);
    take_visits();
    let error = f
        .call(
            &owner(),
            "session.read",
            json!({"from_ordinal":2,"limit":1,"media":"blocks"}),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "reply_too_large");
    assert_eq!(
        error.detail.unwrap()["subject"],
        json!({"kind":"message","session":key,"ordinal":2})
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
            .end,
        2
    );
}
