use super::*;
use crate::bridge::shim_v4::{Batch, WindowIngest};

// Added rows use a fixed timestamp later than the SDK fixture's setup turns.
fn row(id: &str) -> Value {
    json!({"info":{"id":id,"role":"user","time":{"created":1_000_000}},"parts":[{"id":format!("{id}-text"),"type":"text","text":id}]})
}

pub(super) async fn resync(f: &Fixture, values: Vec<Value>) {
    let key = owner().session_ref().unwrap();
    let session = f.runner.session(&key).unwrap().unwrap();
    f.host
        .sessions
        .lock()
        .unwrap()
        .get_mut(&session.host.as_ref().unwrap().id.0)
        .unwrap()
        .rows = values.iter().map(Value::to_string).collect();
    let values = if let Some((at, marker)) =
        values.iter().enumerate().rev().find(|(_, row)| {
            crate::compaction::opencode::marker(row) && row["info"]["summary"] != true
        }) {
        let tail = marker["parts"]
            .as_array()
            .into_iter()
            .flatten()
            .find_map(|part| part["tail_start_id"].as_str());
        let from = tail
            .and_then(|mid| values.iter().position(|row| row["info"]["id"] == mid))
            .unwrap_or(at + 2);
        std::iter::once(marker.clone())
            .chain(values.get(at + 1).cloned())
            .chain(
                values
                    .iter()
                    .skip(from)
                    .filter(|row| {
                        !crate::compaction::opencode::marker(row) && row["info"]["summary"] != true
                    })
                    .cloned(),
            )
            .collect()
    } else {
        values
    };
    f.runner
        .batch(
            &key,
            Batch {
                lineage: session.lineage,
                base: None,
                messages: vec![],
                steps: vec![],
                refusal: None,
                resync: Some(json!({"reason":"removed","messages":values})),
            },
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn a_partial_native_suffix_snapshot_cannot_commit_a_gapped_window() {
    partial_native_snapshot(true).await;
}

#[tokio::test]
async fn an_uncut_native_snapshot_cannot_start_above_zero() {
    partial_native_snapshot(false).await;
}

async fn partial_native_snapshot(has_cut: bool) {
    let mut h = compaction_tests::hosted();
    h.admit().await;
    h.read().await;
    if has_cut {
        cut(&h, 1, 0).await;
    }
    h.f.call(&owner(), "session.send", send("later input", "later"))
        .await
        .unwrap();
    h.f.host.answer(&h.f.host.only(), "later answer", None);
    let page = h.read().await;
    let last = page["messages"].as_array().unwrap().last().unwrap()["message"].clone();
    let values = if has_cut {
        let pair = h.f.host.session(|host| host.markers[0].clone());
        vec![pair[0].clone(), pair[1].clone(), last]
    } else {
        vec![last]
    };
    let key = h.session_ref();
    let session = h.f.runner.session(&key).unwrap().unwrap();
    let result =
        h.f.runner
            .batch(
                &key,
                Batch {
                    lineage: session.lineage.clone(),
                    base: None,
                    messages: vec![],
                    steps: vec![],
                    refusal: None,
                    resync: Some(json!({"reason":"removed","messages":values})),
                },
            )
            .await;
    assert_eq!(result.unwrap_err(), "native_window_incomplete");
    assert_eq!(
        h.f.runner.session(&key).unwrap().unwrap().lineage,
        session.lineage
    );
    h.restart();
    assert_eq!(
        h.read().await["messages"].as_array().unwrap().len(),
        if has_cut { 3 } else { 4 }
    );
}

#[tokio::test]
async fn suffix_revert_raises_history_version_expires_removed_cursor_and_ends_history() {
    let h = compaction_tests::hosted();
    h.admit().await;
    let kept = h.read().await["messages"].as_array().unwrap().clone();
    let surviving = h.f.host.session(|session| {
        session
            .rows
            .iter()
            .map(|raw| serde_json::from_str::<Value>(raw).unwrap())
            .collect::<Vec<_>>()
    });
    h.f.host.push_raw(&row("removed-user").to_string());
    h.f.host.push_raw(&row("removed-tail").to_string());
    h.f.observe(&h.session_ref()).await;
    let before = h.f.runner.head(&owner(), &json!({})).await.unwrap();
    let page: Value = serde_json::from_str(
        &h.f.runner
            .history(&owner(), &json!({"limit":1}))
            .await
            .unwrap(),
    )
    .unwrap();
    let cursor = page["older"].as_str().unwrap().to_owned();
    resync(&h.f, surviving).await;
    let after = h.f.runner.head(&owner(), &json!({})).await.unwrap();
    assert!(
        after["history_version"].as_u64().unwrap() > before["history_version"].as_u64().unwrap()
    );
    assert_eq!(
        h.f.runner
            .history(&owner(), &json!({"cursor":cursor}))
            .await
            .unwrap_err()
            .code,
        "cursor_expired"
    );
    let mut params = json!({"limit":1});
    let mut mids = Vec::new();
    for _ in 0..=kept.len() {
        let page: Value =
            serde_json::from_str(&h.f.runner.history(&owner(), &params).await.unwrap()).unwrap();
        mids.extend(
            page["messages"]
                .as_array()
                .unwrap()
                .iter()
                .map(|entry| entry["mid"].clone()),
        );
        match page["older"].as_str() {
            Some(cursor) => params = json!({"cursor":cursor,"limit":1}),
            None => {
                mids.reverse();
                assert_eq!(
                    mids,
                    kept.iter()
                        .map(|entry| entry["mid"].clone())
                        .collect::<Vec<_>>()
                );
                return;
            }
        }
    }
    panic!("history did not end at the surviving prefix: {mids:?}");
}

#[tokio::test]
async fn unrevert_without_cleanup_keeps_lineage_and_setup() {
    let h = compaction_tests::hosted();
    h.admit().await;
    let before = h.read().await;
    for revert in [json!({"messageID":"not-cleaned"}), Value::Null] {
        h.f.runner
            .events(
                &h.session_ref(),
                crate::bridge::shim_v4::EventBatch {
                    batch: vec![
                        json!({"type":"session.updated","properties":{"info":{"revert":revert}}}),
                    ],
                    gap: false,
                },
            )
            .await
            .unwrap();
        h.f.observe(&h.session_ref()).await;
    }
    assert_eq!(h.read().await["lineage_id"], before["lineage_id"]);
    assert_eq!(
        h.mc.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| call["method"] == "compaction.setup")
            .count(),
        1
    );
}

#[tokio::test]
async fn revert_reuses_removed_ordinal_only_on_a_new_lineage() {
    let f = fixture();
    f.call(&owner(), "session.send", send("hello", "first"))
        .await
        .unwrap();
    f.host.push_raw(&row("removed").to_string());
    f.observe(&owner().session_ref().unwrap()).await;
    let before = f.call(&owner(), "session.read", json!({})).await.unwrap();
    let surviving: Vec<_> = f.host.session(|session| {
        session
            .rows
            .iter()
            .take(1)
            .map(|raw| serde_json::from_str(raw).unwrap())
            .collect()
    });
    resync(&f, surviving).await;
    f.host.push_raw(&row("new").to_string());
    f.observe(&owner().session_ref().unwrap()).await;
    let after = f.call(&owner(), "session.read", json!({})).await.unwrap();
    assert_ne!(after["lineage_id"], before["lineage_id"]);
    assert_eq!(
        after["messages"][0]["ordinal"],
        before["messages"][0]["ordinal"]
    );
    assert_eq!(
        after["messages"][1]["ordinal"],
        before["messages"][1]["ordinal"]
    );
    assert_eq!(after["messages"][1]["mid"], "new");
}

#[tokio::test]
async fn revert_read_stays_window_sized() {
    const W: usize = 32;
    for rendered in [false, true] {
        for n in [20_000, 1_000] {
            let h = compaction_tests::hosted();
            let f = &h.f;
            if rendered {
                h.admit().await;
                h.read().await;
            } else {
                f.call(&owner(), "session.send", send("hello", "first"))
                    .await
                    .unwrap();
            }
            let key = owner().session_ref().unwrap();
            f.observe(&key).await;
            let session = f.runner.session(&key).unwrap().unwrap();
            let start = f
                .runner
                .store
                .snapshot(&key, |tx| {
                    Ok(tx.entry_catalog(&session.lineage)?.entry_count as usize)
                })
                .unwrap();
            let first = n - 1 - W;
            let raws: Vec<_> = (start..n - 1)
                .map(|index| row(&format!("seed-{index}")).to_string())
                .collect();
            f.host
                .sessions
                .lock()
                .unwrap()
                .get_mut(&session.host.as_ref().unwrap().id.0)
                .unwrap()
                .rows
                .extend(raws.clone());
            f.runner
                .store
                .write(&key, |tx| {
                    let inputs: Vec<_> = raws
                        .iter()
                        .map(|raw| store::window::WindowInput {
                            entry: store::transcript::NewEntry {
                                raw,
                                written_at: 1,
                                run_id: None,
                                delivered_as: None,
                                tag_rendered: rendered,
                            },
                            tags: &[],
                        })
                        .collect();
                    tx.ingest_window(
                        &session,
                        &inputs,
                        Some(&store::window::WindowCut {
                            marker_written_at: None,
                            fold_seed: None,
                            first_ordinal: first as u64,
                            mid: "native-cut".into(),
                            summary_mid: "native-summary".into(),
                            first_mid: format!("seed-{first}"),
                            digest: "a".repeat(64),
                            head: None,
                        }),
                    )?;
                    let mut cut = tx.window_cut(&session.lineage)?.unwrap();
                    cut.fold_seed =
                        tx.export_window_fold_seed(&session.lineage, (first - 1) as u64)?;
                    tx.set_window_cut(&session.lineage, Some(&cut))
                })
                .unwrap();
            let marker = json!({"info":{"id":"native-cut","role":"user"},"parts":[{"type":"compaction","tail_start_id":format!("seed-{first}")} ]});
            let summary = json!({"info":{"id":"native-summary","role":"assistant","summary":true,"finish":"stop","parentID":"native-cut","time":{"completed":1}},"parts":[{"type":"text","text":"head"}]});
            let removed = row("removed-after-cut").to_string();
            f.host
                .sessions
                .lock()
                .unwrap()
                .get_mut(&session.host.as_ref().unwrap().id.0)
                .unwrap()
                .rows
                .extend([marker.to_string(), summary.to_string(), removed.clone()]);
            f.runner
                .store
                .write(&key, |tx| {
                    tx.ingest_window(
                        &session,
                        &[store::window::WindowInput {
                            entry: store::transcript::NewEntry {
                                raw: &removed,
                                written_at: 1,
                                run_id: None,
                                delivered_as: None,
                                tag_rendered: rendered,
                            },
                            tags: &[],
                        }],
                        None,
                    )?;
                    Ok(())
                })
                .unwrap();
            if rendered {
                h.compaction()
                    .restart_numbering(&key, (first + 1) as u64)
                    .unwrap();
            }
            f.runner.observe(&key).await;
            f.host
                .sessions
                .lock()
                .unwrap()
                .get_mut(&session.host.as_ref().unwrap().id.0)
                .unwrap()
                .rows
                .pop();
            let surviving: Vec<_> = (first..n - 1)
                .map(|index| row(&format!("seed-{index}")))
                .collect();
            let array: Vec<_> = [marker, summary]
                .into_iter()
                .chain(surviving.iter().cloned())
                .collect();
            let host_reads = f.host.history_reads.load(Ordering::SeqCst);
            store::entries::take_visits();
            f.runner
                .batch(
                    &key,
                    Batch {
                        lineage: session.lineage.clone(),
                        base: None,
                        messages: vec![],
                        steps: vec![],
                        refusal: None,
                        resync: Some(json!({"reason":"removed","messages":array})),
                    },
                )
                .await
                .unwrap();
            f.observed_windows
                .lock()
                .unwrap()
                .insert(key.clone(), surviving);
            assert!(matches!(
                h.step().await,
                crate::compaction::service::StepOutcome::Send(_)
            ));
            let head = f.runner.head(&owner(), &json!({})).await.unwrap();
            let cost = store::entries::take_visits();
            assert_eq!(head["first_ordinal"], first);
            assert_eq!(
                f.host.history_reads.load(Ordering::SeqCst),
                host_reads,
                "revert requested host history for N={n}"
            );
            assert!(
                cost.body_rows <= W + 8,
                "N={n}, W={W}, tags={rendered}: {cost:?}"
            );
            eprintln!("REVERT_COST N={n} W={W} tags={rendered} rows_read={} rebuild_rows={} host_list_reads=0",cost.body_rows,cost.rebuild_rows);
        }
    }
}

#[tokio::test]
async fn resync_batches_publish_only_the_complete_window() {
    let f = fixture();
    f.call(&owner(), "session.send", send("hello", "first"))
        .await
        .unwrap();
    let key = owner().session_ref().unwrap();
    let session = f.runner.session(&key).unwrap().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    for (offset, finished) in [(0, false), (1, true)] {
        let value = row(&format!("new-{offset}"));
        let reply = f
            .runner
            .batch(
                &key,
                Batch {
                    lineage: session.lineage.clone(),
                    base: None,
                    messages: vec![crate::bridge::shim_v4::Message {
                        mid: format!("new-{offset}"),
                        live: false,
                        point_read: false,
                        tag_rendered: Some(false),
                        digest: store::transcript::digest(&value),
                        model_digest: None,
                        edit: None,
                        tags: vec![],
                        message: value,
                    }],
                    steps: vec![],
                    refusal: None,
                    resync: Some(
                        json!({"id":id,"offset":offset,"final":finished,"reason":"removed"}),
                    ),
                },
            )
            .await
            .unwrap();
        assert!(reply.staged);
        let current = f.runner.session(&key).unwrap().unwrap();
        if !finished {
            assert_eq!(current.lineage, session.lineage);
        } else {
            assert_ne!(current.lineage, session.lineage);
            assert_eq!(
                f.runner
                    .store
                    .snapshot(&key, |tx| tx.window_len(&current.lineage))
                    .unwrap(),
                2
            );
        }
    }
}

#[tokio::test]
async fn revert_retires_live_sources_and_subscription_cursors_at_its_boundary() {
    let f = fixture();
    f.call(&owner(), "session.send", send("hello", "first"))
        .await
        .unwrap();
    let key = owner().session_ref().unwrap();
    let mut old_stream = f.runner.subscribe(&owner(), &json!({})).await.unwrap();
    let old_events = vec![
        json!({"type":"message.updated","properties":{"info":{"id":"removed-live","role":"assistant","time":{"created":2}}}}),
        json!({"type":"message.part.updated","properties":{"part":{"messageID":"removed-live","id":"tool","type":"tool","tool":"read","callID":"gone","state":{"status":"running","input":{"private":"old arguments"}}}}}),
    ];
    f.runner
        .events(
            &key,
            crate::bridge::shim_v4::EventBatch {
                batch: old_events.clone(),
                gap: false,
            },
        )
        .await
        .unwrap();
    f.runner
        .store
        .write(&key, |tx| {
            tx.note_pending_native(
                "removed-live",
                &json!({"parts":[{"type":"tool","state":{"status":"pending"}}]}),
            )
        })
        .unwrap();
    let frames = f.runner.poll(&mut old_stream).unwrap();
    let old_cursor = frames
        .iter()
        .find(|frame| frame["event"]["type"] == "tool_started")
        .unwrap()["cursor"]
        .clone();
    f.runner
        .store
        .snapshot(&key, |tx| {
            assert!(tx.live_tool("removed-live", "gone")?.is_some());
            Ok(())
        })
        .unwrap();
    resync(&f, vec![]).await;
    f.runner
        .store
        .snapshot(&key, |tx| {
            assert!(tx.live_tool("removed-live", "gone")?.is_none());
            assert!(!tx.pending_call_mids()?.contains(&"removed-live".into()));
            assert!(tx.source_retired("removed-live")?);
            Ok(())
        })
        .unwrap();
    let mut late = old_events;
    late.push(json!({"type":"message.part.updated","properties":{"part":{"messageID":"removed-live","id":"text","type":"text","text":"retired source text"}}}));
    f.runner
        .events(
            &key,
            crate::bridge::shim_v4::EventBatch {
                batch: late,
                gap: false,
            },
        )
        .await
        .unwrap();
    let mut fresh = f
        .runner
        .subscribe(&owner(), &json!({"from":"start"}))
        .await
        .unwrap();
    let frames = f.runner.poll(&mut fresh).unwrap();
    assert_eq!(frames[0]["runner_event"], "lineage_changed");
    assert!(frames
        .iter()
        .all(|frame| frame["event"]["type"] != "tool_started"
            && frame["event"]["mid"] != "removed-live"));
    let error = f
        .runner
        .subscribe(&owner(), &json!({"from":old_cursor}))
        .await
        .unwrap_err();
    assert_eq!(error.code, "invalid_params");
    assert_eq!(error.detail.unwrap()["field"], "from");
    let stored = f.runner.store.events_after(&key, None, 1000).unwrap();
    assert!(stored
        .iter()
        .any(|(_, frame)| frame["event"]["tool_call_id"] == "gone"));
    assert!(stored
        .iter()
        .all(|(_, frame)| frame["event"].get("arguments").is_none()));
}

#[tokio::test]
async fn render_sequence_survives_typed_writes_restart_and_backup_restore() {
    let h = compaction_tests::hosted();
    h.admit().await;
    let key = h.session_ref();
    let session = h.f.runner.session(&key).unwrap().unwrap();
    let path = h.f._dir.path().join("store.db");
    let backup = h.f._dir.path().join("render-backup.db");
    let handle = crate::high_water::test_handle(&h.f.store);
    let first =
        h.f.runner
            .store
            .write(&key, |tx| tx.record_renders(2))
            .unwrap();
    h.f.runner
        .store
        .write(&key, |tx| {
            tx.put_session(&session, 1_000_000)?;
            tx.put_transport(&json!({"lineage":session.lineage}))?;
            Ok(())
        })
        .unwrap();
    assert_eq!(
        h.f.runner
            .store
            .snapshot(&key, |tx| tx.render_seq())
            .unwrap(),
        first
    );
    h.f.store
        .with_read(|conn| conn.backup(rusqlite::DatabaseName::Main, &backup, None))
        .unwrap();
    let handed =
        h.f.runner
            .store
            .write(&key, |tx| tx.record_renders(3))
            .unwrap();
    handle.close().unwrap();
    let source = rusqlite::Connection::open(&backup).unwrap();
    let mut destination = rusqlite::Connection::open(&path).unwrap();
    rusqlite::backup::Backup::new(&source, &mut destination)
        .unwrap()
        .run_to_completion(256, std::time::Duration::ZERO, None)
        .unwrap();
    drop(destination);
    let repaired = crate::high_water::open(h.f.store.clone(), &path).unwrap();
    assert!(repaired.report().scrubbed);
    let restored = store::Store::open(h.f.store.clone())
        .unwrap()
        .with_high_water(repaired.clone());
    assert!(restored.snapshot(&key, |tx| tx.render_seq()).unwrap() >= handed);
    let next = restored.write(&key, |tx| tx.record_renders(1)).unwrap();
    assert!(next > handed);
    repaired.close().unwrap();
    let reopened = crate::high_water::open(h.f.store.clone(), &path).unwrap();
    assert!(!reopened.report().scrubbed);
    let restarted = store::Store::open(h.f.store.clone())
        .unwrap()
        .with_high_water(reopened);
    assert_eq!(
        restarted.snapshot(&key, |tx| tx.render_seq()).unwrap(),
        next
    );
}

/// A native removal on a session whose bodies live only in OpenCode's database (the
/// runner keeps index rows) starts a new history line. The removed message is already
/// gone from that database, so deciding what changed must not read it back.
#[tokio::test]
async fn a_native_removal_of_a_body_only_the_harness_holds_starts_a_new_line() {
    let f = fixture();
    f.call(&owner(), "session.send", send("hello", "first"))
        .await
        .unwrap();
    let key = owner().session_ref().unwrap();
    let native = f.host.session(|s| s.native.clone());
    let user: Value = f
        .host
        .session(|s| serde_json::from_str(&s.rows[0]).unwrap());
    // Messages as the plugin reports them: OpenCode's reader shape.
    let shaped = |id: &str| {
        json!({"info":{"id":id,"sessionID":native,"role":"user","time":{"created":1_000_000}},
               "parts":[{"id":format!("{id}-text"),"sessionID":native,"messageID":id,"type":"text","text":id}]})
    };
    let (kept, removed) = (shaped("kept"), shaped("removed"));
    let dir = tempfile::tempdir().unwrap();
    let (database, harness) = store::harness_content::test_database(
        dir.path(),
        &native,
        &[user.clone(), kept.clone(), removed.clone()],
    );
    f.runner
        .store
        .write(&key, |tx| {
            tx.put_content_locator(&store::harness_content::ContentLocator::Opencode {
                database,
                session: native.clone(),
            })
        })
        .unwrap();
    f.host.push_raw(&kept.to_string());
    f.host.push_raw(&removed.to_string());
    f.observe(&key).await;
    let before = f.call(&owner(), "session.read", json!({})).await.unwrap();
    assert_eq!(before["messages"].as_array().unwrap().len(), 3, "{before}");
    // OpenCode deletes the message and its parts, then reports the removal.
    harness
        .execute("DELETE FROM part WHERE message_id='removed'", [])
        .unwrap();
    harness
        .execute("DELETE FROM message WHERE id='removed'", [])
        .unwrap();
    resync(&f, vec![user, kept]).await;
    let after = f.call(&owner(), "session.read", json!({})).await.unwrap();
    assert_ne!(
        after["lineage_id"], before["lineage_id"],
        "the removal didn't start a new history line"
    );
    let mids: Vec<_> = after["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["mid"].clone())
        .collect();
    assert!(!mids.contains(&json!("removed")), "{after}");
}

/// A turn OpenCode deleted while only OpenCode held its bodies: the runner's next
/// observation must notice the removal and start a new history line, instead of
/// failing to read a body that is gone.
#[tokio::test]
async fn an_observation_after_the_harness_deleted_a_reply_starts_a_new_line() {
    let f = fixture();
    f.call(&owner(), "session.send", send("hello", "first"))
        .await
        .unwrap();
    let key = owner().session_ref().unwrap();
    let native = f.host.session(|s| s.native.clone());
    let user: Value = f
        .host
        .session(|s| serde_json::from_str(&s.rows[0]).unwrap());
    let reply = json!({"info":{"id":"msg_reply","sessionID":native,"role":"assistant","parentID":user["info"]["id"],
                       "finish":"stop","path":{"cwd":"/project","root":"/project"},"time":{"created":2_000_000,"completed":2_000_001}},
                       "parts":[{"id":"prt_reply","sessionID":native,"messageID":"msg_reply","type":"text","text":"done"}]});
    let dir = tempfile::tempdir().unwrap();
    let (database, harness) =
        store::harness_content::test_database(dir.path(), &native, &[user.clone(), reply.clone()]);
    f.runner
        .store
        .write(&key, |tx| {
            tx.put_content_locator(&store::harness_content::ContentLocator::Opencode {
                database,
                session: native.clone(),
            })
        })
        .unwrap();
    // OpenCode answers the turn.
    {
        let id = f.host.only();
        let mut sessions = f.host.sessions.lock().unwrap();
        let session = sessions.get_mut(&id).unwrap();
        session.rows.push(reply.to_string());
        session.busy = false;
    }
    f.observe(&key).await;
    let before = f.call(&owner(), "session.read", json!({})).await.unwrap();
    assert_eq!(before["messages"].as_array().unwrap().len(), 2, "{before}");
    let (_, opened) = f.runner.window_state(&key, None).unwrap();
    let acked = opened.fields["acked"].clone();
    assert_eq!(acked["mid"], "msg_reply", "{acked}");
    assert_eq!(acked["last_part_id"], "prt_reply", "{acked}");
    // OpenCode deletes the reply.
    harness
        .execute("DELETE FROM part WHERE message_id='msg_reply'", [])
        .unwrap();
    harness
        .execute("DELETE FROM message WHERE id='msg_reply'", [])
        .unwrap();
    {
        let id = f.host.only();
        f.host
            .sessions
            .lock()
            .unwrap()
            .get_mut(&id)
            .unwrap()
            .rows
            .pop();
    }
    // The plugin must still be able to open its window, or it can never report the
    // deletion: the acknowledged position comes from the index, unchanged.
    let (_, reopened) = f
        .runner
        .window_state(&key, None)
        .expect("the window didn't open after the harness deleted its newest message");
    assert_eq!(reopened.fields["acked"], acked);
    f.observe(&key).await;
    let errors = f
        .runner
        .observation_errors
        .lock()
        .unwrap()
        .get(&key)
        .cloned();
    let after = f.call(&owner(), "session.read", json!({})).await;
    assert!(errors.is_none(), "the observation failed: {errors:?}");
    let after = after.unwrap();
    assert_ne!(
        after["lineage_id"], before["lineage_id"],
        "the deletion didn't start a new history line: {after}"
    );
    assert_eq!(after["messages"].as_array().unwrap().len(), 1, "{after}");
}
