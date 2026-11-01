use super::*;
use crate::bridge::shim_v4::{Batch, WindowIngest};
use crate::compaction::contract::{
    lineage::MessageRef,
    view::{CompactionView, ViewCut, ViewRange},
};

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

async fn cut(h: &compaction_tests::Hosted, version: u64, through: u64) {
    let page = h.read().await;
    let first = page["messages"][0]["ordinal"].as_u64().unwrap();
    let mid = page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["ordinal"] == through)
        .unwrap()["mid"]
        .as_str()
        .unwrap();
    let view = CompactionView::new(
        h.session_ref(),
        version,
        page["lineage_id"].as_str().unwrap(),
        MessageRef {
            ordinal: through,
            mid: mid.into(),
        },
        vec![ViewRange::replace(
            first,
            through + 1,
            json!([{"info":{"role":"user"},"parts":[{"type":"text","text":"head"}]}]).to_string(),
        )],
    )
    .with_cut(ViewCut::new(format!("cut-{version}"), through));
    h.deliver(&view).await;
    let outcome = h.step().await;
    assert!(
        matches!(outcome, crate::compaction::service::StepOutcome::Send(_)),
        "cut version {version}: {outcome:?}"
    );
    assert_eq!(
        h.f.runner.head(&owner(), &json!({})).await.unwrap()["first_ordinal"],
        through + 1
    );
}

#[tokio::test]
async fn an_old_line_step_does_not_acknowledge_an_unactivated_cut() {
    let h = compaction_tests::hosted();
    h.admit().await;
    let key = h.session_ref();
    h.f.runner.open(&key).await.unwrap();
    let before = h.f.runner.head(&owner(), &json!({})).await.unwrap();
    let view = h.summary_view(1, 0, true).await;
    h.deliver(&view).await;
    let previous_notices = h.bus.notices.lock().unwrap().len();
    h.f.call(&owner(), "session.send", send("next input", "next"))
        .await
        .unwrap();

    // A hook with an unacknowledged older render proceeds on the old line,
    // without installing the native marker. Report that ordinary model step.
    h.f.confirm_step().await;
    let fallback = h.f.runner.hold(&key, 0).await.unwrap();
    assert!(!fallback.to_string().contains("summary v1"), "{fallback}");
    h.read().await;
    let head = h.f.runner.head(&owner(), &json!({})).await.unwrap();
    assert_eq!(head["lineage_id"], before["lineage_id"]);
    assert_eq!(h.f.host.session(|session| session.markers.len()), 0);
    let notices = h.bus.notices.lock().unwrap();
    assert!(
        notices.len() > previous_notices,
        "the step must publish a notice"
    );
    assert!(
        notices.iter().all(|notice| {
            notice.applied_view_version != Some(1)
                || Some(notice.lineage_id.as_str()) != before["lineage_id"].as_str()
        }),
        "a cut was acknowledged as applied before its native marker and new lineage: {notices:?}"
    );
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
async fn an_empty_reverted_window_keeps_descent_for_its_first_notice() {
    let h = compaction_tests::hosted();
    h.admit().await;
    let original = h.read().await;
    cut(&h, 1, 0).await;
    let removed = original["messages"][1]["mid"].clone();
    let native = h.f.host.session(|host| {
        host.rows
            .iter()
            .map(|raw| serde_json::from_str::<Value>(raw).unwrap())
            .take_while(|row| row["info"]["id"] != removed)
            .collect::<Vec<_>>()
    });
    resync(&h.f, native).await;
    let head = h.f.runner.head(&owner(), &json!({})).await.unwrap();
    assert_eq!(head["first_ordinal"], 1);
    assert!(h.read().await["messages"].as_array().unwrap().is_empty());
    h.f.call(
        &owner(),
        "session.send",
        send("input after empty revert", "after-empty-revert"),
    )
    .await
    .unwrap();
    h.read().await;
    let notices = h.bus.notices.lock().unwrap();
    let first = notices
        .iter()
        .find(|notice| Some(notice.lineage_id.as_str()) == head["lineage_id"].as_str())
        .unwrap();
    let descent = first
        .descends_from
        .as_ref()
        .expect("first notice lost its empty-window ancestry");
    assert_eq!(
        Some(descent.lineage_id.as_str()),
        original["lineage_id"].as_str()
    );
    assert_eq!(descent.through_ordinal, 0);
    assert_eq!(
        descent.through_digest,
        thalamus_runner_core::compaction::notice::message_digest(
            &original["messages"][0]["message"]
        )
    );
}

#[tokio::test]
async fn native_order_two_cut_revert_keeps_the_previous_cut() {
    for revert_at in [2, 3] {
        let mut h = compaction_tests::hosted();
        h.admit().await;
        let key = h.session_ref();
        h.read().await;
        h.f.call(&owner(), "session.send", send("second input", "second"))
            .await
            .unwrap();
        h.f.host.answer(&h.f.host.only(), "second answer", None);
        h.read().await;
        h.f.runner.open(&key).await.unwrap();
        let original = h.read().await;
        let previous_head = original["messages"][1]["mid"].clone();
        let revert_mid = original["messages"][revert_at]["mid"]
            .as_str()
            .unwrap()
            .to_owned();
        for (version, through) in [(1, 1), (2, 3)] {
            let page = h.read().await;
            let entries = page["messages"].as_array().unwrap();
            let first = entries[0]["ordinal"].as_u64().unwrap();
            let last = entries.last().unwrap();
            let end = last["ordinal"].as_u64().unwrap() + 1;
            assert!(end > through + 1, "each cut must retain a tail");
            let view = CompactionView::new(
            &key, version, page["lineage_id"].as_str().unwrap(),
            MessageRef { ordinal: end - 1, mid: last["mid"].as_str().unwrap().into() },
            vec![ViewRange::replace(first, through + 1,
                json!([{"info":{"role":"user"},"parts":[{"type":"text","text":format!("fold {version}")}]}]).to_string()),
                ViewRange::keep(through + 1, end)],
        ).with_cut(ViewCut::new(format!("tail-cut-{version}"), through));
            h.deliver(&view).await;
            let (_, state) = h.f.runner.window_state(&key, None).unwrap();
            assert_eq!(
                state.fields.get("cut_ready"),
                Some(&json!(true)),
                "cut {version}: {state:?}; pending={:?}; staged={:?}; due={:?}",
                h.compaction().engine(&key).unwrap().pending(),
                h.compaction().engine(&key).unwrap().staged_cut(),
                h.compaction().marker_due(&key)
            );
            let activated = h.f.runner.cut(&key).await.unwrap();
            assert_eq!(activated["first_ordinal"], through + 1, "{activated}");
            if version == 1 {
                h.f.call(&owner(), "session.send", send("third input", "third"))
                    .await
                    .unwrap();
                h.f.host.answer(&h.f.host.only(), "third answer", None);
                h.read().await;
            }
        }
        let mut native = h.f.host.session(|host| {
            host.rows
                .iter()
                .map(|raw| serde_json::from_str::<Value>(raw).unwrap())
                .collect::<Vec<_>>()
        });
        let position = |row: &Value| {
            (
                row["info"]["time"]["created"].as_u64().unwrap(),
                row["info"]["id"].as_str().unwrap().to_owned(),
            )
        };
        native.sort_by_key(&position);
        let from = native
            .iter()
            .position(|row| row["info"]["id"] == revert_mid)
            .unwrap();
        native.truncate(from);
        // OpenCode pages by (time_created, id) and native undo removes the suffix.
        // Do not preserve an earlier marker by hand: it must survive that ordering.
        resync(&h.f, native).await;
        let head = h.f.runner.head(&owner(), &json!({})).await.unwrap();
        assert_eq!(head["first_ordinal"], 2, "{head}");
        assert_eq!(head["cut"]["mid"], previous_head);
        assert_eq!(
            h.read().await["messages"].as_array().unwrap().len(),
            revert_at - 2
        );
        h.restart();
        let reopened = h.f.runner.head(&owner(), &json!({})).await.unwrap();
        assert_eq!(reopened["first_ordinal"], 2);
        assert_eq!(reopened["cut"]["mid"], previous_head);
    }
}

#[tokio::test]
async fn a_view_fetch_does_not_hold_the_cut_lock_or_install_on_its_old_lineage() {
    let h = compaction_tests::hosted();
    h.admit().await;
    let key = h.session_ref();
    h.f.runner.open(&key).await.unwrap();
    h.deliver(&h.summary_view(1, 0, true).await).await;
    let second = h.summary_view(2, 0, true).await;
    h.mc.hold_view.store(true, Ordering::SeqCst);
    let delivery = h.deliver(&second);
    tokio::pin!(delivery);
    tokio::select! {
        _ = h.mc.view_started.notified() => {},
        _ = &mut delivery => panic!("view fetch was not held"),
    }
    let activated = tokio::time::timeout(std::time::Duration::from_secs(30), h.f.runner.cut(&key))
        .await
        .expect("view fetch held the mutation guard")
        .unwrap();
    assert!(activated["lineage"].is_string(), "{activated}");
    h.mc.view_release.notify_one();
    assert_eq!(delivery.await, 1);
    let engine = h.compaction().engine(&key).unwrap();
    assert_eq!(engine.applied().unwrap().0, 1);
    assert_eq!(engine.pending(), None);
    assert_eq!(
        h.f.runner.head(&owner(), &json!({})).await.unwrap()["lineage_id"],
        activated["lineage"]
    );
}

#[tokio::test]
async fn a_cut_waits_for_a_short_preparation_lock_holder() {
    let h = compaction_tests::hosted();
    h.admit().await;
    let key = h.session_ref();
    h.f.runner.open(&key).await.unwrap();
    h.deliver(&h.summary_view(1, 0, true).await).await;
    let guard = h.f.runner.lock(&key).await;
    let cut = h.f.runner.cut(&key);
    tokio::pin!(cut);
    tokio::select! {
        biased;
        answer = &mut cut => panic!("a short lock holder must not decline the cut: {answer:?}"),
        _ = tokio::task::yield_now() => {}
    }
    drop(guard);
    let activated = cut.await.unwrap();
    assert!(activated["lineage"].is_string(), "{activated}");
    assert_eq!(activated["first_ordinal"], 1);
    assert_eq!(h.f.host.session(|session| session.markers.len()), 1);
}

#[tokio::test(start_paused = true)]
async fn an_expired_cut_lock_budget_keeps_the_old_line_and_retries() {
    let h = compaction_tests::hosted();
    h.admit().await;
    let key = h.session_ref();
    h.f.runner.open(&key).await.unwrap();
    let before = h.f.runner.head(&owner(), &json!({})).await.unwrap();
    h.deliver(&h.summary_view(1, 0, true).await).await;
    let guard = h.f.runner.lock(&key).await;
    let cut = h.f.runner.cut(&key);
    tokio::pin!(cut);
    tokio::select! {
        biased;
        answer = &mut cut => panic!("cut did not wait for its budget: {answer:?}"),
        _ = tokio::task::yield_now() => {}
    }
    tokio::time::advance(std::time::Duration::from_secs(2)).await;
    assert_eq!(cut.await.unwrap()["reason"], "cut_deadline");
    drop(guard);
    assert_eq!(
        h.f.runner.head(&owner(), &json!({})).await.unwrap()["lineage_id"],
        before["lineage_id"]
    );
    assert_eq!(h.compaction().engine(&key).unwrap().applied(), None);
    assert_eq!(h.f.host.session(|session| session.markers.len()), 0);
    assert!(h.f.runner.cut(&key).await.unwrap()["lineage"].is_string());
}

#[tokio::test]
async fn step_applied_cut_reaches_the_window_handshake() {
    let h = compaction_tests::hosted();
    h.admit().await;
    let key = h.session_ref();
    let before = h.f.runner.head(&owner(), &json!({})).await.unwrap();
    let mut user = row("msg_signed_user");
    user["info"]["model"] = json!({"providerID":"p","modelID":"m"});
    user["info"]["agent"] = json!("agent");
    user["info"]["time"]["created"] = json!(100);
    h.f.host.push_raw(&user.to_string());
    h.f.host.push_raw(&json!({"info":{"id":"msg_signed","role":"assistant","parentID":"msg_signed_user","finish":"tool-calls","time":{"created":101,"completed":102}},"parts":[{"id":"signed","type":"reasoning","text":"thinking","metadata":{"signature":"signed"}}]}).to_string());
    h.f.observe(&key).await;
    h.f.runner.open(&key).await.unwrap();
    let view = h.summary_view(1, 0, true).await;
    h.deliver(&view).await;
    assert_eq!(h.compaction().engine(&key).unwrap().applied(), None);
    h.f.host.answer(&h.f.host.only(), "turn completed", None);
    h.f.observe(&key).await;
    h.mc.hold_setup.store(true, Ordering::SeqCst);
    tokio::select! {
        answer = h.f.runner.hold(&key, 0) => { answer.unwrap(); }
        _ = h.mc.setup_started.notified() => panic!("the hold waited for cut preparation"),
    }
    assert!(h.mc.hold_setup.swap(false, Ordering::SeqCst));
    assert_eq!(
        h.compaction().marker_due(&key).unwrap(),
        Some((1, "cut1".into(), 0))
    );
    let ready = h.f.runner.watch(&key, 0).await.unwrap();
    assert_eq!(ready.fields.get("cut_ready"), Some(&json!(true)));
    h.f.runner.hold(&key, 0).await.unwrap();
    let (_, ready) = h.f.runner.window_state(&key, None).unwrap();
    assert_ne!(ready.fields.get("view_dirty"), Some(&json!(true)));
    let activated = h.f.runner.cut(&key).await.unwrap();
    assert_ne!(activated["lineage"], before["lineage_id"]);
    assert_eq!(activated["first_ordinal"], 1);
    assert_eq!(h.f.host.session(|session| session.markers.len()), 1);
}

#[tokio::test]
async fn ride_applied_cut_reaches_the_window_handshake() {
    let h = compaction_tests::hosted();
    h.admit().await;
    let key = h.session_ref();
    h.f.runner.open(&key).await.unwrap();
    let view = h.summary_view(1, 0, true).await;
    *h.mc.ride.lock().unwrap() = Some(json!({"answer":"view","view":view}));
    let answer =
        h.f.runner
            .ride(
                &key,
                crate::bridge::shim_v4::RewriteRide {
                    cause: crate::compaction::contract::ride::RideCause::SurfaceChange,
                    model: "p/m".into(),
                    surface_digest: None,
                    sent_ttl_ms: None,
                    deadline_ms: 10_000,
                },
            )
            .await
            .unwrap();
    assert!(answer.get("view").is_some(), "{answer}");
    assert_eq!(
        h.compaction().marker_due(&key).unwrap(),
        Some((1, "cut1".into(), 0))
    );
    let ready = h.f.runner.watch(&key, 0).await.unwrap();
    assert_eq!(ready.fields.get("cut_ready"), Some(&json!(true)));
    assert_eq!(h.f.runner.cut(&key).await.unwrap()["first_ordinal"], 1);
}

#[tokio::test]
async fn cut_ready_is_carried_by_the_ack_that_fences_its_watch() {
    let h = compaction_tests::hosted();
    h.admit().await;
    let key = h.session_ref();
    h.f.runner.open(&key).await.unwrap();
    let view = h.summary_view(1, 0, true).await;
    h.deliver(&view).await;
    let session = h.f.runner.session(&key).unwrap().unwrap();
    let ack =
        h.f.runner
            .batch(
                &key,
                Batch {
                    lineage: session.lineage,
                    base: None,
                    messages: vec![],
                    steps: vec![],
                    refusal: None,
                    resync: None,
                },
            )
            .await
            .unwrap();
    let ack = serde_json::to_value(ack).unwrap();
    assert!(ack["seq"].is_u64());
    assert_eq!(ack["cut_ready"], true);
}

#[tokio::test]
async fn cutting_view_can_replace_the_first_retained_entry() {
    let h = compaction_tests::hosted();
    h.admit().await;
    let key = h.session_ref();
    h.f.host.push_raw(&row("retained-extra-1").to_string());
    h.f.host.push_raw(&row("retained-extra-2").to_string());
    h.f.observe(&key).await;
    h.f.runner.open(&key).await.unwrap();
    let page = h.read().await;
    let view = CompactionView::new(
        &key, 1, page["lineage_id"].as_str().unwrap(),
        MessageRef { ordinal: 3, mid: page["messages"][3]["mid"].as_str().unwrap().into() },
        vec![
            ViewRange::replace(0,1,json!([{"info":{"role":"user"},"parts":[{"type":"text","text":"history head"}]}]).to_string()),
            ViewRange::replace(1,4,json!([{"info":{"role":"user"},"parts":[{"type":"text","text":"folded retained tail"}]}]).to_string()),
        ],
    ).with_cut(ViewCut::new("crossing-cut",0));
    h.deliver(&view).await;
    assert_eq!(
        h.compaction().marker_due(&key).unwrap(),
        Some((1, "crossing-cut".into(), 0))
    );
    let ready = h.f.runner.watch(&key, 0).await.unwrap();
    assert_eq!(ready.fields.get("cut_ready"), Some(&json!(true)));
    assert_eq!(h.f.runner.cut(&key).await.unwrap()["first_ordinal"], 1);
}

#[tokio::test]
async fn a_revert_clears_a_cut_that_was_ready_but_not_written() {
    let h = compaction_tests::hosted();
    h.admit().await;
    let key = h.session_ref();
    h.f.runner.open(&key).await.unwrap();
    let view = h.summary_view(1, 0, true).await;
    h.deliver(&view).await;
    let (_, staged) = h.f.runner.window_state(&key, None).unwrap();
    assert_eq!(staged.fields.get("cut_ready"), Some(&json!(true)));
    let values =
        h.f.host
            .session(|session| vec![serde_json::from_str::<Value>(&session.rows[0]).unwrap()]);
    resync(&h.f, values).await;
    let opened = h.f.runner.open(&key).await.unwrap();
    assert_eq!(opened.fields.get("cut_ready"), Some(&json!(false)));
    assert!(h.f.host.session(|session| session.markers.is_empty()));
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
async fn revert_below_cut_starts_at_newest_cut_at_or_below() {
    let h = compaction_tests::hosted();
    h.admit().await;
    let root = h.read().await["lineage_id"].clone();
    let seed =
        h.f.runner
            .store
            .snapshot(&h.session_ref(), |tx| {
                tx.export_window_fold_seed(root.as_str().unwrap(), 0)
            })
            .unwrap();
    cut(&h, 1, 0).await;
    let mut later = row("later-user");
    later["info"]["model"] = json!({"providerID":"p","modelID":"m"});
    later["info"]["agent"] = json!("agent");
    h.f.host.push_raw(&later.to_string());
    let mut tail = row("later-tail");
    tail["info"]["time"]["created"] = json!(1_000_001);
    h.f.host.push_raw(&tail.to_string());
    h.f.observe(&h.session_ref()).await;
    cut(&h, 2, 2).await;
    let old = h.read().await["lineage_id"].clone();
    let values = h.f.host.session(|session| {
        session
            .rows
            .iter()
            .map(|raw| serde_json::from_str::<Value>(raw).unwrap())
            .take_while(|row| row["info"]["id"] != "later-user")
            .collect()
    });
    resync(&h.f, values).await;
    let head = h.f.call(&owner(), "session.head", json!({})).await.unwrap();
    assert_eq!(head["first_ordinal"], 1);
    assert_ne!(head["lineage_id"], old);
    let setup =
        h.mc.calls
            .lock()
            .unwrap()
            .iter()
            .rfind(|call| call["method"] == "compaction.setup")
            .cloned()
            .unwrap();
    assert_eq!(setup["params"]["descends_from"]["lineage_id"], root);
    assert_eq!(setup["params"]["descends_from"]["through_ordinal"], 0);
    assert_eq!(h.read().await["messages"][0]["ordinal"], 1);
    let current = h.f.runner.session(&h.session_ref()).unwrap().unwrap();
    assert_eq!(
        h.f.runner
            .store
            .snapshot(&h.session_ref(), |tx| tx
                .export_window_fold_seed(&current.lineage, 0))
            .unwrap(),
        seed
    );
}

#[tokio::test]
async fn revert_after_cut_descends_from_surviving_prefix_without_renumbering() {
    let h = compaction_tests::hosted();
    h.admit().await;
    cut(&h, 1, 0).await;
    let mut kept = row("kept-after-cut");
    kept["info"]["model"] = json!({"providerID":"p","modelID":"m"});
    kept["info"]["agent"] = json!("agent");
    h.f.host.push_raw(&kept.to_string());
    h.f.host.push_raw(&row("removed-after-cut").to_string());
    h.f.observe(&h.session_ref()).await;
    let before = h.read().await;
    let old = before["lineage_id"].clone();
    let surviving: Vec<_> = before["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|entry| entry["mid"] != "removed-after-cut")
        .cloned()
        .collect();
    let through = surviving.last().unwrap()["ordinal"].clone();
    let values = h.f.host.session(|session| {
        session
            .rows
            .iter()
            .map(|raw| serde_json::from_str::<Value>(raw).unwrap())
            .take_while(|message| message["info"]["id"] != "removed-after-cut")
            .collect()
    });
    resync(&h.f, values).await;
    let head = h.f.call(&owner(), "session.head", json!({})).await.unwrap();
    assert_ne!(head["lineage_id"], old);
    assert_eq!(head["first_ordinal"], 1);
    let after = h.read().await;
    assert_eq!(after["messages"].as_array().unwrap(), &surviving);
    let setups: Vec<_> =
        h.mc.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| call["method"] == "compaction.setup")
            .cloned()
            .collect();
    assert_eq!(setups.len(), 3);
    assert_eq!(setups[2]["params"]["descends_from"]["lineage_id"], old);
    assert_eq!(
        setups[2]["params"]["descends_from"]["through_ordinal"],
        through
    );
    h.read().await;
    assert!(matches!(
        h.step().await,
        crate::compaction::service::StepOutcome::Send(_)
    ));
    assert_eq!(
        h.mc.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| call["method"] == "compaction.setup")
            .count(),
        3
    );
}

/// A host cut from before the runner adopted the session starts a lineage without
/// `descends_from`, and Setup runs again for it, once. (A tag-only Setup checkpoint is
/// incomplete for a `message_checkpoint` runner and fails by name; see
/// `an_incomplete_message_checkpoint_fails_setup_by_name`.)
#[tokio::test]
async fn pre_adoption_cut_runs_setup_again() {
    let h = compaction_tests::hosted();
    h.admit().await;
    h.read().await;
    *h.mc.setup.lock().unwrap() = Some(
        json!({"answer":"ready","initial":{"compaction_id":"head","version":1,"range":{"from":0,"to":0},"replacement":[]}}),
    );
    let marker = json!({"info":{"id":"external-cut","role":"user","time":{"created":11}},"parts":[{"type":"compaction","tail_start_id":"external-tail"}]});
    let summary = json!({"info":{"id":"external-summary","role":"assistant","summary":true,"finish":"stop","parentID":"external-cut","time":{"completed":1}},"parts":[{"type":"text","text":"old summary"}]});
    let mut tail = row("external-tail");
    tail["info"]["time"] = json!({"created":22});
    resync(&h.f, vec![marker, summary, tail]).await;
    let head = h.f.call(&owner(), "session.head", json!({})).await.unwrap();
    assert_eq!(head["cut"]["mid"], "external-cut");
    assert_eq!(head["cut"]["written_at"], 11);
    let setups: Vec<Value> =
        h.mc.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| call["method"] == "compaction.setup")
            .cloned()
            .collect();
    assert_eq!(setups.len(), 2);
    assert!(setups[1]["params"].get("descends_from").is_none());
    h.read().await;
    h.step().await;
    assert_eq!(
        h.mc.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| call["method"] == "compaction.setup")
            .count(),
        2
    );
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
async fn cut_activates_only_after_a_verified_marker() {
    let h = compaction_tests::hosted();
    h.admit().await;
    let before = h.read().await;
    let highest = h
        .compaction()
        .current_numbering(&h.session_ref(), before["lineage_id"].as_str().unwrap())
        .unwrap()
        .highest();
    let before_head = h.f.runner.head(&owner(), &json!({})).await.unwrap();
    let view = h.summary_view(1, 0, true).await;
    h.deliver(&view).await;
    h.f.runner.prepare_window(&h.session_ref()).await.unwrap();
    h.f.host.fail_marker.store(true, Ordering::SeqCst);
    assert_eq!(
        h.f.runner.cut(&h.session_ref()).await.unwrap()["nothing"],
        true
    );
    assert_eq!(
        h.f.runner
            .session(&h.session_ref())
            .unwrap()
            .unwrap()
            .lineage,
        before["lineage_id"]
    );
    assert!(h.f.host.session(|session| session.markers.is_empty()));
    h.f.host.fail_marker.store(false, Ordering::SeqCst);
    let activated = h.f.runner.cut(&h.session_ref()).await.unwrap();
    assert_ne!(activated["lineage"], before["lineage_id"]);
    assert_eq!(activated["first_ordinal"], 1);
    let current: Value =
        serde_json::from_str(&h.f.runner.read(&owner(), &json!({})).await.unwrap()).unwrap();
    assert_eq!(
        current["messages"][0]["tags"],
        before["messages"][1]["tags"]
    );
    assert_eq!(
        h.compaction()
            .current_numbering(&h.session_ref(), activated["lineage"].as_str().unwrap())
            .unwrap()
            .highest(),
        highest
    );
    assert_eq!(
        h.f.runner.head(&owner(), &json!({})).await.unwrap()["history_version"],
        before_head["history_version"]
    );
    assert_eq!(
        h.mc.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| call["method"] == "compaction.setup")
            .count(),
        2
    );
}

#[tokio::test]
async fn cut_handshake_reads_no_transcript_bodies() {
    let h = compaction_tests::hosted();
    h.admit().await;
    h.read().await;
    let view = h.summary_view(1, 0, true).await;
    h.deliver(&view).await;
    h.f.runner.prepare_window(&h.session_ref()).await.unwrap();
    store::entries::take_visits();
    assert!(h
        .f
        .runner
        .cut(&h.session_ref())
        .await
        .unwrap()
        .get("lineage")
        .is_some());
    let cost = store::entries::take_visits();
    assert_eq!(
        cost.body_rows, 0,
        "cut reread a body already available during preparation: {cost:?}"
    );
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
async fn cut_retires_sources_below_its_first_ordinal() {
    let h = compaction_tests::hosted();
    let run = h.admit().await;
    let before = h.read().await;
    let mid = before["messages"][1]["mid"].as_str().unwrap();
    let call = cortexkit_role_llm_runner::tool_calls::RunToolCall::new(
        "stale",
        "read",
        json!({"old":true}),
        "indeterminate",
        1,
    )
    .with_position(0);
    h.f.runner
        .store
        .write(&h.session_ref(), |tx| {
            tx.put_live_call(run["run_id"].as_str().unwrap(), mid, &call)?;
            tx.note_pending_native(
                mid,
                &json!({"parts":[{"type":"tool","state":{"status":"pending"}}]}),
            )
        })
        .unwrap();
    cut(&h, 1, 1).await;
    h.f.runner
        .store
        .snapshot(&h.session_ref(), |tx| {
            assert!(tx.live_tool(mid, "stale")?.is_none());
            assert!(!tx.pending_call_mids()?.contains(&mid.to_owned()));
            Ok(())
        })
        .unwrap();
}

#[tokio::test]
async fn a_ready_cut_preserves_session_changes_after_preparation() {
    let h = compaction_tests::hosted();
    h.admit().await;
    h.read().await;
    let key = h.session_ref();
    h.deliver(&h.summary_view(1, 0, true).await).await;
    let mut latest = h.f.runner.session(&key).unwrap().unwrap();
    latest.retention = Some(7);
    latest.last_activity += 7;
    h.f.runner
        .store
        .write(&key, |tx| tx.put_session(&latest, 1_000_000))
        .unwrap();
    let cut = h.f.runner.cut(&key).await.unwrap();
    assert!(cut["lineage"].is_string(), "{cut}");
    let active = h.f.runner.session(&key).unwrap().unwrap();
    assert_eq!(
        active.retention,
        Some(7),
        "a cut cannot restore the prepared session's older policy"
    );
    assert_eq!(active.last_activity, latest.last_activity);
}

#[tokio::test]
async fn render_races_reprepare_one_cut_without_repeating_setup() {
    let mut h = compaction_tests::hosted();
    h.admit().await;
    h.read().await;
    let key = h.session_ref();
    h.deliver(&h.summary_view(1, 0, true).await).await;
    let parent = h.f.runner.session(&key).unwrap().unwrap().lineage;
    let mid =
        h.f.runner
            .store
            .snapshot(&key, |tx| Ok(tx.entry_catalog(&parent)?.last_mid.unwrap()))
            .unwrap();
    for _render in 0..2 {
        h.f.batch(vec![crate::bridge::shim_v4::Step {
            included_through_mid: Some(mid.clone()),
            ..Default::default()
        }])
        .await;
        assert_eq!(
            h.f.runner.cut(&key).await.unwrap()["reason"],
            "stale_cut_preparation"
        );
        h.f.runner.prepare_window(&key).await.unwrap();
    }
    h.restart();
    h.f.runner.prepare_window(&key).await.unwrap();
    let setups: Vec<_> =
        h.mc.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| call["method"] == "compaction.setup")
            .map(|call| call["params"]["lineage_id"].clone())
            .collect();
    eprintln!("SETUP_LINEAGES {setups:?}");
    assert_eq!(setups.len(),2,"one initial Setup and one for the cut; re-preparing the same cut must reuse its accepted Setup");
    let cut = h.f.runner.cut(&key).await.unwrap();
    assert!(cut["lineage"].is_string(), "{cut}");
    assert_eq!(setups[1], cut["lineage"]);
    let mut message = row("msg_after_first_cut");
    // Use a real SDK row's user agent and model for the post-cut message.
    message["info"] = h.f.host.session(|host| {
        host.rows
            .iter()
            .map(|raw| serde_json::from_str::<Value>(raw).unwrap())
            .find(|row| row["info"]["role"] == "user")
            .unwrap()["info"]
            .clone()
    });
    message["info"]["id"] = json!("msg_after_first_cut");
    message["info"]["time"]["created"] = json!(h.f.host.session(|host| host
        .rows
        .iter()
        .map(
            |raw| serde_json::from_str::<Value>(raw).unwrap()["info"]["time"]["created"]
                .as_u64()
                .unwrap()
        )
        .max()
        .unwrap()
        + 1));
    h.f.host.push_raw(&message.to_string());
    h.f.runner
        .batch(
            &key,
            Batch {
                lineage: cut["lineage"].as_str().unwrap().into(),
                base: None,
                messages: vec![crate::bridge::shim_v4::Message {
                    mid: "msg_after_first_cut".into(),
                    live: false,
                    point_read: false,
                    tag_rendered: Some(true),
                    digest: store::transcript::digest(&message),
                    model_digest: None,
                    edit: None,
                    tags: vec![],
                    message,
                }],
                steps: vec![],
                refusal: None,
                resync: None,
            },
        )
        .await
        .unwrap();
    let page: Value =
        serde_json::from_str(&h.f.runner.read(&owner(), &json!({})).await.unwrap()).unwrap();
    let last = page["messages"].as_array().unwrap().last().unwrap();
    let second =
        CompactionView::new(
            key.clone(),
            2,
            cut["lineage"].as_str().unwrap(),
            MessageRef {
                ordinal: last["ordinal"].as_u64().unwrap(),
                mid: last["mid"].as_str().unwrap().into(),
            },
            vec![ViewRange::replace(
            1,
            2,
            json!([{"info":{"role":"user"},"parts":[{"type":"text","text":"second head"}]}])
                .to_string(),
        ), ViewRange::keep(2,3)],
        )
        .with_cut(ViewCut::new("further-cut", 1));
    h.deliver(&second).await;
    h.f.runner.hold(&key, 0).await.unwrap();
    h.f.runner.prepare_window(&key).await.unwrap();
    let further = h.f.runner.cut(&key).await.unwrap();
    let engine = h.compaction().engine(&key).unwrap();
    let events: Vec<String> =
        h.f.store
            .with_read(|conn| {
                let mut q =
                    conn.prepare("SELECT tokens FROM runner_compaction_event WHERE session=?1")?;
                let rows = q.query_map([&key], |row| row.get(0))?;
                rows.collect()
            })
            .unwrap();
    assert!(further["lineage"].is_string(), "{further}; active={:?}; view_lineage={}; applied={:?}; pending={:?}; due={:?}; events={events:?}; notices={:?}",h.f.runner.session(&key).unwrap().unwrap().lineage,second.lineage_id,engine.applied(),engine.pending(),h.compaction().marker_due(&key).unwrap(),h.bus.notices.lock().unwrap().last());
    assert_ne!(further["lineage"], cut["lineage"]);
    let setups: Vec<_> =
        h.mc.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| call["method"] == "compaction.setup")
            .map(|call| call["params"]["lineage_id"].clone())
            .collect();
    assert_eq!(
        setups.len(),
        3,
        "each further cut needs exactly one additional Setup"
    );
    assert_eq!(setups[2], further["lineage"]);
    let head = h.f.call(&owner(), "session.head", json!({})).await.unwrap();
    assert_eq!(
        head["first_ordinal"], 2,
        "the second cut covers absolute ordinal 1"
    );
    assert_eq!(head["cut"]["mid"], page["messages"][0]["mid"]);
    let below =
        h.f.call(&owner(), "session.read", json!({"from_ordinal":1}))
            .await
            .unwrap_err();
    assert_eq!(below.code, "before_lineage_start");
    assert_eq!(below.detail.unwrap()["first_ordinal"], 2);
    let kept =
        h.f.call(&owner(), "session.read", json!({"from_ordinal":2}))
            .await
            .unwrap();
    assert_eq!(kept["messages"].as_array().unwrap().len(), 1);
    assert_eq!(kept["messages"][0]["ordinal"], last["ordinal"]);
    assert_eq!(kept["messages"][0]["mid"], last["mid"]);
    assert_eq!(kept["messages"][0]["tags"], last["tags"]);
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

#[tokio::test]
async fn an_old_line_render_stales_a_prepared_cut_even_without_an_append() {
    let h = compaction_tests::hosted();
    h.admit().await;
    h.read().await;
    let key = h.session_ref();
    let view = h.summary_view(1, 0, true).await;
    h.deliver(&view).await;
    let original = h.f.runner.session(&key).unwrap().unwrap().lineage;
    let mid =
        h.f.runner
            .store
            .snapshot(&key, |tx| {
                Ok(tx.entry_catalog(&original)?.last_mid.unwrap())
            })
            .unwrap();
    let before =
        h.f.runner
            .store
            .snapshot(&key, |tx| tx.render_seq())
            .unwrap();
    h.f.batch(vec![crate::bridge::shim_v4::Step {
        included_through_mid: Some(mid.clone()),
        cut_declined: true,
        ..Default::default()
    }])
    .await;
    let declined = h.f.runner.cut(&key).await.unwrap();
    assert_eq!(
        declined["reason"], "stale_cut_preparation",
        "a rendered old line must fence its prepared checkpoint: {declined}"
    );
    assert_eq!(h.f.runner.recovery_status()["native_cuts_declined"], 2);
    assert_eq!(h.f.runner.session(&key).unwrap().unwrap().lineage, original);
    assert_eq!(
        h.f.runner
            .store
            .snapshot(&key, |tx| tx.render_seq())
            .unwrap(),
        before + 1
    );
    h.f.batch(vec![crate::bridge::shim_v4::Step {
        included_through_mid: Some(mid),
        ..Default::default()
    }])
    .await;
    assert_eq!(
        h.f.runner
            .store
            .snapshot(&key, |tx| tx.render_seq())
            .unwrap(),
        before + 2
    );
    h.f.runner.prepare_window(&key).await.unwrap();
    let cut = h.f.runner.cut(&key).await.unwrap();
    assert!(
        cut["lineage"].is_string(),
        "a fresh off-hook preparation must activate: {cut}"
    );
    assert_eq!(
        h.f.runner
            .store
            .snapshot(&key, |tx| tx.render_seq())
            .unwrap(),
        before + 2
    );
    let page = h.read().await;
    assert_eq!(page["messages"][0]["tags"][0]["tag"], "§2§");
}

#[tokio::test]
async fn a_prepared_cut_carries_an_append_before_its_native_handshake() {
    let h = compaction_tests::hosted();
    h.admit().await;
    h.read().await;
    let key = h.session_ref();
    h.f.runner.open(&key).await.unwrap();
    let view = h.summary_view(1, 1, true).await;
    h.deliver(&view).await;
    let original = h.f.runner.session(&key).unwrap().unwrap().lineage;
    h.f.host
        .push_raw(&row("msg_appended_before_cut").to_string());
    h.f.batch(vec![]).await;
    let raw: Vec<Value> = h.f.host.session(|host| {
        host.rows
            .iter()
            .map(|raw| serde_json::from_str(raw).unwrap())
            .collect()
    });
    assert_eq!(
        h.f.runner
            .store
            .snapshot(&key, |tx| Ok(tx.entry_catalog(&original)?.entry_count))
            .unwrap(),
        3
    );
    store::entries::take_visits();
    let cut = h.f.runner.cut(&key).await.unwrap();
    assert_eq!(
        store::entries::take_visits().body_rows,
        0,
        "catch-up must finish off the native hook"
    );
    assert!(
        cut["lineage"].is_string(),
        "a normal append invalidated a ready cut: {cut}"
    );
    assert_ne!(cut["lineage"], original);
    let head = h.f.runner.head(&owner(), &json!({})).await.unwrap();
    assert_eq!(head["first_ordinal"], 2);
    let page = h.read().await;
    assert_eq!(page["messages"][0]["ordinal"], 2);
    assert_eq!(page["messages"][0]["mid"], "msg_appended_before_cut");
    assert_eq!(page["messages"][0]["tags"][0]["tag"], "§4§");
    let painted=std::process::Command::new("node")
        .current_dir(std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../.."))
        .args(["--input-type=module","-e",r#"
import { createWindow } from './opencode-plugin/thalamus/shim/window.mjs';
const {raw,cut}=JSON.parse(process.argv[1]);
const window=createWindow({initial:{lineage:'old',first_ordinal:0,checkpoint:0,render_tags:true,view:{view_version:0,edits:[]}}});
window.step(structuredClone(raw.slice(0,2)));
window.acknowledge({accepted:true,assigned:raw.slice(0,2).map((entry,ordinal)=>({mid:entry.info.id,ordinal}))});
const messages=structuredClone(raw); await window.before(messages,async()=>({})); window.push(cut); window.installCut(messages,cut); window.step(messages);
console.log(JSON.stringify(messages.at(-1).parts[0].text));
"#])
        .arg(json!({"raw":raw,"cut":cut}).to_string()).output().unwrap();
    assert!(
        painted.status.success(),
        "{}",
        String::from_utf8_lossy(&painted.stderr)
    );
    let model_text: String = serde_json::from_slice(&painted.stdout).unwrap();
    assert!(model_text.starts_with("§4§ "), "{model_text}");
}

#[tokio::test]
async fn a_send_survives_cut_preparation_during_its_host_limit_read() {
    let h = compaction_tests::hosted();
    let (reply, original, cut) = send_during_cut_preparation(&h, false).await;
    assert!(cut.is_none());
    let reply = reply.expect("preparing a view does not invalidate the host's limits");
    assert!(reply["run_id"].is_string(), "{reply}");
    assert_eq!(
        h.f.runner
            .session(&h.session_ref())
            .unwrap()
            .unwrap()
            .lineage,
        original
    );
}

#[tokio::test]
async fn a_send_refuses_a_new_lineage_during_its_host_limit_read() {
    let h = compaction_tests::hosted();
    let (reply, original, cut) = send_during_cut_preparation(&h, true).await;
    let cut = cut.unwrap();
    assert_ne!(cut["lineage"], original);
    let error = reply.unwrap_err();
    assert_eq!(error.code, "transient");
    assert_eq!(
        h.f.runner
            .session(&h.session_ref())
            .unwrap()
            .unwrap()
            .lineage,
        cut["lineage"]
    );
    let sends: Vec<SendRecord> =
        h.f.runner
            .store
            .snapshot(&h.session_ref(), |tx| tx.sends())
            .unwrap();
    assert_eq!(
        sends.len(),
        1,
        "a stale host lookup cannot admit another send"
    );
}

async fn send_during_cut_preparation(
    h: &compaction_tests::Hosted,
    activate: bool,
) -> (Result<Value, Refusal>, String, Option<Value>) {
    h.admit().await;
    h.read().await;
    let key = h.session_ref();
    let original = h.f.runner.session(&key).unwrap().unwrap().lineage;
    let view = h.summary_view(1, 0, true).await;
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (resume, released) = tokio::sync::oneshot::channel();
    *h.f.host.pause_next_ceiling.lock().unwrap() = Some((entered, released));
    let runner = h.f.runner.clone();
    let send = tokio::spawn(async move {
        runner
            .send(
                &owner(),
                json!({"prompt":"next turn", "send_id":"after-preparation"}),
            )
            .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), waiting)
        .await
        .expect("send did not reach its host limit lookup")
        .unwrap();
    h.deliver(&view).await;
    let cut = if activate {
        Some(h.f.runner.cut(&key).await.unwrap())
    } else {
        None
    };
    resume.send(()).unwrap();
    (send.await.unwrap(), original, cut)
}

#[tokio::test]
async fn a_cut_succeeds_while_a_background_finished_read_is_in_flight() {
    let h = compaction_tests::hosted();
    h.admit().await;
    let key = h.session_ref();
    h.read().await;
    h.f.runner.open(&key).await.unwrap();
    let view = h.summary_view(1, 0, true).await;
    h.deliver(&view).await;
    let lineage = h.f.runner.session(&key).unwrap().unwrap().lineage;
    let mut late = row("msg_late_finished");
    late["info"]["role"] = json!("assistant");
    late["info"]["finish"] = json!("stop");
    late["info"]["time"]["completed"] = json!(2);
    h.f.host.push_raw(&late.to_string());
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (resume, released) = tokio::sync::oneshot::channel();
    *h.f.host.pause_next_message.lock().unwrap() = Some((entered, released));
    let runner = h.f.runner.clone();
    let reference = key.clone();
    let work = tokio::spawn(async move {
        runner
            .batch(
                &reference,
                Batch {
                    lineage,
                    base: None,
                    steps: vec![],
                    refusal: None,
                    resync: None,
                    messages: vec![crate::bridge::shim_v4::Message {
                        mid: "msg_late_finished".into(),
                        live: false,
                        point_read: true,
                        tag_rendered: None,
                        tags: vec![],
                        digest: "placeholder".into(),
                        model_digest: None,
                        edit: None,
                        message: json!({"info":{"id":"msg_late_finished"},"parts":[]}),
                    }],
                },
            )
            .await
    });
    waiting.await.unwrap();
    let cut = tokio::time::timeout(std::time::Duration::from_secs(30), h.f.runner.cut(&key))
        .await
        .expect("the cut waited behind the held point read")
        .unwrap();
    let floor = if cut.get("lineage").is_some() {
        h.f.runner.observe(&key).await;
        Some(
            h.f.runner
                .session(&key)
                .unwrap()
                .unwrap()
                .compaction
                .unwrap(),
        )
    } else {
        None
    };
    resume.send(()).unwrap();
    let result = work.await.unwrap();
    assert!(
        cut.get("lineage").is_some(),
        "background native read blocked the cut: {cut}"
    );
    assert_eq!(result.unwrap_err(), "reopen");
    let current = h.f.runner.session(&key).unwrap().unwrap();
    assert_eq!(current.lineage, cut["lineage"]);
    assert!(h
        .f
        .runner
        .store
        .snapshot(&key, |tx| tx.message_assignment("msg_late_finished"))
        .unwrap()
        .is_none());
    let current = current.compaction.unwrap();
    let floor = floor.unwrap();
    assert_eq!(
        (
            current.tag_floor,
            current.notice_floor,
            current.applied_floor
        ),
        (floor.tag_floor, floor.notice_floor, floor.applied_floor)
    );
}

#[tokio::test]
async fn cut_never_waits_for_setup_or_view_preparation() {
    let h = compaction_tests::hosted();
    h.admit().await;
    h.read().await;
    let view = h.summary_view(1, 0, true).await;
    h.mc.hold_setup.store(true, Ordering::SeqCst);
    let delivery = h.deliver(&view);
    tokio::pin!(delivery);
    tokio::select! {
        _ = h.mc.setup_started.notified() => {},
        _ = &mut delivery => panic!("cut Setup was not held"),
    }
    assert_eq!(
        tokio::time::timeout(
            std::time::Duration::from_secs(30),
            h.f.runner.cut(&h.session_ref())
        )
        .await
        .expect("the cut waited behind held Setup")
        .unwrap()["nothing"],
        true
    );
    h.mc.setup_release.notify_one();
    assert_eq!(delivery.await, 1);
}

#[tokio::test]
async fn cut_setup_leaves_current_reads_and_steps_alone() {
    let h = compaction_tests::hosted();
    h.admit().await;
    let before = h.read().await;
    let view = h.summary_view(1, 0, true).await;
    h.mc.hold_setup.store(true, Ordering::SeqCst);
    let delivery = h.deliver(&view);
    tokio::pin!(delivery);
    tokio::select! {
        _ = h.mc.setup_started.notified() => {},
        _ = &mut delivery => panic!("cut Setup was not held"),
    }
    let budget = std::time::Duration::from_secs(30);
    let head = tokio::time::timeout(budget, h.f.runner.head(&owner(), &json!({})))
        .await
        .expect("cut Setup held a reader")
        .unwrap();
    assert_eq!(head["lineage_id"], before["lineage_id"]);
    assert_eq!(head["first_ordinal"], 0);
    let step = tokio::time::timeout(budget, h.f.runner.cut(&h.session_ref()))
        .await
        .expect("cut Setup held a model hook")
        .unwrap();
    assert_eq!(step["nothing"], true);
    h.mc.setup_release.notify_one();
    assert_eq!(delivery.await, 1);
    let activated = h.f.runner.cut(&h.session_ref()).await.unwrap();
    assert_ne!(activated["lineage"], before["lineage_id"]);
}

#[tokio::test]
async fn a_cut_carries_retained_media_indexes_and_reclaims_old_ones() {
    let h = compaction_tests::hosted();
    h.admit().await;
    let before = h.read().await;
    let photo = json!({"info":{"id":"photo","role":"user","time":{"created":2}},"parts":[{"id":"photo-part","type":"file","mime":"image/png","url":"data:image/png;base64,AQID"}]});
    h.f.host.push_raw(&photo.to_string());
    h.f.observe(&h.session_ref()).await;
    let sha = format!("{:x}", sha2::Sha256::digest([1u8, 2, 3]));
    cut(&h, 1, 0).await;
    let current = h.f.runner.session(&h.session_ref()).unwrap().unwrap();
    let old = before["lineage_id"].as_str().unwrap();
    assert_ne!(current.lineage, old);
    h.f.runner
        .store
        .snapshot(&h.session_ref(), |tx| {
            assert_eq!(
                tx.indexed_media(&current.lineage, &sha)?.unwrap().0,
                "photo"
            );
            assert!(tx.indexed_media(old, &sha)?.is_none());
            Ok(())
        })
        .unwrap();
}

/// A cut whose Setup is answered with a checkpoint (or names a cut the provider
/// doesn't know) fails for good: the session stays on its line and durably records
/// the Setup's reason for the plugin, without marking the cut ready.
#[tokio::test]
async fn a_cut_whose_setup_fails_for_good_keeps_its_lineage_and_records_a_durable_refusal() {
    for (answer, reason) in [
        (
            json!({"answer":"ready","initial":{"compaction_id":"head","version":1,"range":{"from":0,"to":0},"replacement":[]},"checkpoint":{"tag_checkpoint":9,"cut":"old"}}),
            "checkpoint_on_descent",
        ),
        (
            json!({"answer":"refuse","code":"unknown_cut","reason":"unknown_cut"}),
            "unknown_cut",
        ),
    ] {
        let h = compaction_tests::hosted();
        h.admit().await;
        let before = h.read().await;
        let key = h.session_ref();
        let view = h.summary_view(1, 0, true).await;
        *h.mc.setup.lock().unwrap() = Some(answer);
        h.deliver(&view).await;
        let session = h.f.runner.session(&key).unwrap().unwrap();
        assert_eq!(json!(session.lineage), before["lineage_id"], "{reason}");
        let (_, transport) =
            h.f.runner
                .store
                .snapshot(&key, |tx| tx.transport())
                .unwrap();
        assert_eq!(transport["refusal"], json!({"reason": reason}), "{reason}");
        assert_ne!(transport["cut_ready"], json!(true), "{reason}");
    }
}

#[tokio::test]
async fn checkpoint_on_descent_and_unknown_cut_do_not_retry_the_lineage() {
    for answer in [
        json!({"answer":"ready","initial":{"compaction_id":"head","version":1,"range":{"from":0,"to":0},"replacement":[]},"checkpoint":{"tag_checkpoint":9,"cut":"old"}}),
        json!({"answer":"refuse","code":"unknown_cut","reason":"unknown_cut"}),
    ] {
        let h = compaction_tests::hosted();
        h.admit().await;
        h.read().await;
        *h.mc.setup.lock().unwrap() = Some(answer);
        let mut values: Vec<Value> = h.f.host.session(|session| {
            session
                .rows
                .iter()
                .map(|raw| serde_json::from_str(raw).unwrap())
                .collect()
        });
        values[1]["parts"][0]["text"] = json!("rewritten");
        let session = h.f.runner.session(&h.session_ref()).unwrap().unwrap();
        assert_eq!(
            h.f.runner
                .batch(
                    &h.session_ref(),
                    Batch {
                        lineage: session.lineage,
                        base: None,
                        messages: vec![],
                        steps: vec![],
                        refusal: None,
                        resync: Some(json!({"reason":"removed","messages":values}))
                    }
                )
                .await
                .unwrap_err(),
            "compaction_setup_failed"
        );
        let mut failed = h.f.runner.session(&h.session_ref()).unwrap().unwrap();
        let reason = failed.setup_failure.as_ref().unwrap().reason.clone();
        assert!(reason == "unknown_cut" || reason == "checkpoint_on_descent");
        let mut setup_guard = Some(h.f.runner.lock(&h.session_ref()).await);
        assert!(h
            .f
            .runner
            .ensure_setup_guarded(&h.session_ref(), &mut failed, &mut setup_guard)
            .await
            .unwrap()
            .is_err());
        assert_eq!(
            h.mc.calls
                .lock()
                .unwrap()
                .iter()
                .filter(|call| call["method"] == "compaction.setup")
                .count(),
            2
        );
    }
}

/// A Setup the provider refuses as invalid is sent once per lineage, never resent: the
/// same bytes would be refused again, and resending them at every preparation flooded
/// the provider with thousands of identical calls.
#[tokio::test]
async fn a_setup_the_provider_refuses_as_invalid_is_not_resent() {
    let h = compaction_tests::hosted();
    h.admit().await;
    h.read().await;
    *h.mc.refuse_setup.lock().unwrap() = Some("invalid_params".into());
    let mut values: Vec<Value> = h.f.host.session(|session| {
        session
            .rows
            .iter()
            .map(|raw| serde_json::from_str(raw).unwrap())
            .collect()
    });
    values[1]["parts"][0]["text"] = json!("rewritten");
    let session = h.f.runner.session(&h.session_ref()).unwrap().unwrap();
    let setups = || {
        h.mc.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| call["method"] == "compaction.setup")
            .count()
    };
    let before = setups();
    let refused =
        h.f.runner
            .batch(
                &h.session_ref(),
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
            .unwrap_err();
    assert_eq!(refused, "compaction_setup_failed");
    assert_eq!(setups(), before + 1, "the refused Setup was sent once");
    let mut failed = h.f.runner.session(&h.session_ref()).unwrap().unwrap();
    let failure = failed.setup_failure.clone().unwrap();
    assert_eq!(failure.reason, "provider_refused");
    assert_eq!(failure.provider_code.as_deref(), Some("invalid_params"));
    let mut guard = Some(h.f.runner.lock(&h.session_ref()).await);
    for _ in 0..3 {
        assert!(h
            .f
            .runner
            .ensure_setup_guarded(&h.session_ref(), &mut failed, &mut guard)
            .await
            .unwrap()
            .is_err());
    }
    assert_eq!(setups(), before + 1, "a refused Setup was resent");
    // The next send calls it once more (compaction-provider §4, §10).
    drop(guard);
    *h.mc.refuse_setup.lock().unwrap() = None;
    h.f.call(&owner(), "session.send", send("next turn", "second"))
        .await
        .unwrap();
    assert_eq!(
        setups(),
        before + 2,
        "the next send didn't call Setup again"
    );
    let session = h.f.runner.session(&h.session_ref()).unwrap().unwrap();
    assert!(
        session.setup_failure.is_none(),
        "{:?}",
        session.setup_failure
    );
}

/// A cut's Setup the provider refuses is sent once, never again within the same send,
/// and once more at the next send (compaction-provider §4, §10), where the cut
/// activates if the provider accepts it.
#[tokio::test]
async fn a_refused_cut_setup_is_called_again_at_the_next_send() {
    let h = compaction_tests::hosted();
    h.admit().await;
    let key = h.session_ref();
    h.f.observe(&key).await;
    h.f.runner.open(&key).await.unwrap();
    let setups = || {
        h.mc.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| call["method"] == "compaction.setup")
            .count()
    };
    *h.mc.refuse_setup.lock().unwrap() = Some("invalid_params".into());
    let view = h.summary_view(1, 0, true).await;
    let before = setups();
    h.deliver(&view).await;
    h.step().await;
    let refused = setups();
    assert_eq!(refused, before + 1, "the cut's Setup was not called");
    let prepared: Value =
        h.f.runner
            .store
            .snapshot(&key, |tx| tx.prepared_cut::<Value>())
            .unwrap()
            .unwrap();
    assert_eq!(
        prepared["session"]["setup_failure"]["reason"], "provider_refused",
        "{prepared}"
    );
    h.step().await;
    h.step().await;
    assert_eq!(
        setups(),
        refused,
        "a refused cut Setup was resent within the send"
    );
    *h.mc.refuse_setup.lock().unwrap() = None;
    h.f.call(&owner(), "session.send", send("next turn", "second"))
        .await
        .unwrap();
    h.step().await;
    assert_eq!(
        setups(),
        refused + 1,
        "the next send didn't call the cut's Setup again"
    );
    assert_eq!(
        h.f.runner.head(&owner(), &json!({})).await.unwrap()["first_ordinal"],
        1,
        "the cut didn't activate"
    );
}

/// A moved session's Setup checkpoint carries its adoption cut: the lineage starts at
/// `message_count`, its first counted message takes that ordinal, and `session.head`
/// reports the certified `head_cut` (llm-runner §4.3, §9.6).
#[tokio::test]
async fn a_moved_sessions_lineage_starts_at_its_certified_message_count() {
    let h = compaction_tests::hosted();
    let head_cut = json!({"mid":"folded","digest":"d".repeat(64),"written_at":7});
    *h.mc.setup.lock().unwrap() = Some(json!({"answer":"ready",
        "initial":{"compaction_id":"head","version":1,"range":{"from":0,"to":0},"replacement":[]},
        "checkpoint":{"tag_checkpoint":500,"cut":"moved-cut","message_count":42,"head_cut":head_cut}}));
    h.admit().await;
    let head = h.f.call(&owner(), "session.head", json!({})).await.unwrap();
    let failure =
        h.f.runner
            .session(&h.session_ref())
            .unwrap()
            .unwrap()
            .setup_failure;
    if let Some(failure) = &failure {
        panic!("Setup failed: {} / {}", failure.code, failure.reason);
    }
    assert_eq!(head["first_ordinal"], 42, "{head}");
    assert_eq!(head["cut"], head_cut, "{head}");
    // The first counted message is stored at the adoption cut's ordinal. (Reading it
    // back waits for the tag anchor, whose cut this fixture's history doesn't hold.)
    let key = h.session_ref();
    let session = h.f.runner.session(&key).unwrap().unwrap();
    let (first, at_cut) =
        h.f.runner
            .store
            .snapshot(&key, |tx| {
                Ok((
                    tx.entry_catalog(&session.lineage)?.first_ordinal,
                    tx.entry_mid(&session.lineage, 42)?,
                ))
            })
            .unwrap();
    assert_eq!(first, 42);
    assert!(at_cut.is_some(), "no message stored at ordinal 42");
}

/// A checkpoint missing `message_count` or `head_cut` never reads as 0: its Setup fails
/// by name, and the lineage keeps no adoption cut (llm-runner §9.6).
#[tokio::test]
async fn an_incomplete_message_checkpoint_fails_setup_by_name() {
    for checkpoint in [
        json!({"tag_checkpoint":500,"cut":"moved-cut","message_count":42}),
        json!({"tag_checkpoint":500,"cut":"moved-cut","head_cut":{"mid":"folded","digest":"d".repeat(64),"written_at":7}}),
    ] {
        let h = compaction_tests::hosted();
        *h.mc.setup.lock().unwrap() = Some(json!({"answer":"ready",
            "initial":{"compaction_id":"head","version":1,"range":{"from":0,"to":0},"replacement":[]},
            "checkpoint":checkpoint}));
        h.admit().await;
        let session = h.f.runner.session(&h.session_ref()).unwrap().unwrap();
        assert_eq!(
            session
                .setup_failure
                .as_ref()
                .map(|failure| failure.reason.as_str()),
            Some(crate::compaction::service::MESSAGE_CHECKPOINT_INCOMPLETE),
            "{checkpoint}"
        );
        let head = h.f.call(&owner(), "session.head", json!({})).await.unwrap();
        assert!(head.get("cut").is_none(), "{head}");
    }
}

/// A moved head learns its adoption cut from the key on its window's first message,
/// which its plugin sends on open: Setup waits for it, so when Magic Context reads
/// `session.head` during Setup, the head already reports the certified start and cut.
/// A Setup certifying a different boundary fails by name.
#[tokio::test]
async fn a_moved_head_reports_its_adoption_cut_before_setup_runs() {
    for (certified, failure) in [(42, None), (41, Some(super::compaction::ADOPTION_MISMATCH))] {
        let h = compaction_tests::hosted();
        let head_cut = json!({"mid":"folded","digest":"d".repeat(64),"written_at":7});
        *h.mc.setup.lock().unwrap() = Some(json!({"answer":"ready",
            "initial":{"compaction_id":"head","version":1,"range":{"from":certified,"to":certified},"replacement":[]},
            "checkpoint":{"tag_checkpoint":500,"cut":"marker","message_count":certified,"head_cut":head_cut}}));
        let start = json!({"send_id":"start", "plan":compaction_tests::plan(),
            "model":{"provider":"p","model":"m"}});
        h.f.call(&owner(), HOST_START_EXTENSION, start)
            .await
            .unwrap();
        // Host start holds Setup until the plugin says where the head's window starts.
        assert!(
            h.mc.calls
                .lock()
                .unwrap()
                .iter()
                .all(|call| call["method"] != "compaction.setup"),
            "Setup ran before the window start was known"
        );
        let key = h.session_ref();
        // The chat hook opens before any transform, with no marker: that open answers
        // without a view rather than failing, since Setup is still held.
        h.f.runner
            .open(&key)
            .await
            .unwrap_or_else(|refusal| panic!("an open before the marker was refused: {refusal}"));
        assert!(
            h.mc.calls
                .lock()
                .unwrap()
                .iter()
                .all(|call| call["method"] != "compaction.setup"),
            "an open without a marker ran Setup"
        );
        let session = h.f.runner.session(&key).unwrap().unwrap();
        let native = session.host.as_ref().unwrap().native_id.0.clone();
        let marker_key =
            json!({"tag_checkpoint":500,"session":native,"message_count":42,"head_cut":head_cut});
        h.f.runner
            .window_marker(&key, Some(marker_key))
            .await
            .unwrap();
        let head = h.f.call(&owner(), "session.head", json!({})).await.unwrap();
        assert_eq!(head["first_ordinal"], 42, "{head}");
        assert_eq!(head["cut"], head_cut, "{head}");
        let opened = h.f.runner.open(&key).await;
        assert_eq!(
            opened.is_ok(),
            failure.is_none(),
            "certified {certified}: {:?}",
            opened.err()
        );
        let session = h.f.runner.session(&key).unwrap().unwrap();
        assert_eq!(
            session
                .setup_failure
                .as_ref()
                .map(|failure| failure.reason.as_str()),
            failure,
            "certified {certified}"
        );
    }
}

/// Magic Context reads `session.head` and `session.read` while its own Setup is still
/// outstanding (llm-runner §4.1): neither read waits on that Setup or on the session's
/// lock, so the provider's reverse calls never deadlock with the runner's Setup call.
#[tokio::test]
async fn head_and_read_answer_while_setup_is_outstanding() {
    let h = compaction_tests::hosted();
    h.mc.hold_setup
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let reads = async {
        h.mc.setup_started.notified().await;
        let within = std::time::Duration::from_secs(5);
        let head = tokio::time::timeout(within, h.f.call(&owner(), "session.head", json!({})))
            .await
            .expect("session.head waited on the outstanding Setup");
        let read = tokio::time::timeout(within, h.f.call(&owner(), "session.read", json!({})))
            .await
            .expect("session.read waited on the outstanding Setup");
        h.mc.setup_release.notify_one();
        (head, read)
    };
    let (_, (head, read)) = tokio::join!(h.admit(), reads);
    assert!(head.is_ok(), "{head:?}");
    assert!(read.is_ok(), "{read:?}");
}

/// A moved head holds none of its history in the store until its plugin's first step
/// batch reports it, so a view whose edits name those messages can't be rendered yet.
/// The open answers without a view and says the view is pending, instead of refusing,
/// so the plugin can send that batch and open again before its first model step.
#[tokio::test]
async fn a_moved_head_opens_with_its_view_pending_until_its_history_is_stored() {
    let h = compaction_tests::hosted();
    let head_cut = json!({"mid":"folded","digest":"d".repeat(64),"written_at":7});
    *h.mc.setup.lock().unwrap() = Some(json!({"answer":"ready",
        "initial":{"compaction_id":"head","version":1,"range":{"from":42,"to":43},
            "replacement":[{"info":{"role":"user"},"parts":[{"type":"text","text":"summary"}]}]},
        "checkpoint":{"tag_checkpoint":500,"cut":"marker","message_count":42,"head_cut":head_cut}}));
    let start = json!({"send_id":"start", "plan":compaction_tests::plan(),
        "model":{"provider":"p","model":"m"}});
    h.f.call(&owner(), HOST_START_EXTENSION, start)
        .await
        .unwrap();
    let key = h.session_ref();
    let session = h.f.runner.session(&key).unwrap().unwrap();
    let native = session.host.as_ref().unwrap().native_id.0.clone();
    let marker_key =
        json!({"tag_checkpoint":500,"session":native,"message_count":42,"head_cut":head_cut});
    h.f.runner
        .window_marker(&key, Some(marker_key))
        .await
        .unwrap();
    let opened =
        h.f.runner
            .open(&key)
            .await
            .unwrap_or_else(|refusal| panic!("the open was refused: {refusal}"));
    assert_eq!(opened.fields["view_pending"], true, "{:?}", opened.fields);
}

/// A window state built while a cut commits pairs the cut's lineage with the cut's tag
/// checkpoint. The checkpoint used to be read before the state's transaction, so a cut
/// committing in between gave the plugin the new lineage with the old line's numbering,
/// and the model saw a kept message's tag renumbered from 1.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_window_state_built_across_a_cut_carries_that_cuts_checkpoint() {
    let h = compaction_tests::hosted();
    h.admit().await;
    let key = h.session_ref();
    let mut user = row("msg_signed_user");
    user["info"]["model"] = json!({"providerID":"p","modelID":"m"});
    user["info"]["agent"] = json!("agent");
    user["info"]["time"]["created"] = json!(100);
    h.f.host.push_raw(&user.to_string());
    h.f.host.push_raw(&json!({"info":{"id":"msg_signed","role":"assistant","parentID":"msg_signed_user","finish":"tool-calls","time":{"created":101,"completed":102}},"parts":[{"id":"signed","type":"reasoning","text":"thinking","metadata":{"signature":"signed"}}]}).to_string());
    h.f.observe(&key).await;
    h.f.runner.open(&key).await.unwrap();
    let view = h.summary_view(1, 0, true).await;
    h.deliver(&view).await;
    assert_eq!(h.compaction().engine(&key).unwrap().applied(), None);
    h.f.host.answer(&h.f.host.only(), "turn completed", None);
    h.f.observe(&key).await;
    h.mc.hold_setup.store(true, Ordering::SeqCst);
    tokio::select! {
        answer = h.f.runner.hold(&key, 0) => { answer.unwrap(); }
        _ = h.mc.setup_started.notified() => panic!("the hold waited for cut preparation"),
    }
    assert!(h.mc.hold_setup.swap(false, Ordering::SeqCst));
    assert_eq!(
        h.compaction().marker_due(&key).unwrap(),
        Some((1, "cut1".into(), 0))
    );
    let ready = h.f.runner.watch(&key, 0).await.unwrap();
    assert_eq!(ready.fields.get("cut_ready"), Some(&json!(true)));
    h.f.runner.hold(&key, 0).await.unwrap();
    let (reached_tx, reached) = std::sync::mpsc::channel();
    let (resume, resume_rx) = std::sync::mpsc::channel();
    let runner = h.f.runner.clone();
    let building = key.clone();
    let build = tokio::task::spawn_blocking(move || {
        super::window::WINDOW_STATE_PAUSE.with(|pause| pause.set(Some((reached_tx, resume_rx))));
        runner.window_state(&building, None).unwrap()
    });
    tokio::task::spawn_blocking(move || reached.recv().unwrap())
        .await
        .unwrap();
    let activated = h.f.runner.cut(&key).await.unwrap();
    let checkpoint = activated["checkpoint"].as_u64().unwrap();
    assert!(checkpoint > 0, "{activated}");
    resume.send(()).unwrap();
    let (_, state) = build.await.unwrap();
    assert_eq!(state.fields["lineage"], activated["lineage"]);
    assert_eq!(
        state.fields["checkpoint"],
        json!(checkpoint),
        "{:?}",
        state.fields
    );
}

/// A cut's Setup the provider doesn't answer is called once per send, not on every view
/// render: WERNI's cut Setup was called every 12 seconds while ck-mc answered
/// Unavailable. The next send calls it again, and the cut activates once it succeeds.
#[tokio::test]
async fn an_unavailable_cut_setup_is_called_once_per_send() {
    let h = compaction_tests::hosted();
    h.admit().await;
    let key = h.session_ref();
    h.f.observe(&key).await;
    h.f.runner.open(&key).await.unwrap();
    let setups = || {
        h.mc.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| call["method"] == "compaction.setup")
            .count()
    };
    h.mc.unavailable_setup.store(true, Ordering::SeqCst);
    let view = h.summary_view(1, 0, true).await;
    let before = setups();
    h.deliver(&view).await;
    h.step().await;
    let failed = setups();
    assert_eq!(failed, before + 1, "the cut's Setup was not called");
    h.deliver(&view).await;
    h.step().await;
    h.step().await;
    assert_eq!(
        setups(),
        failed,
        "an unavailable cut Setup was called again within the send"
    );
    h.mc.unavailable_setup.store(false, Ordering::SeqCst);
    h.f.call(&owner(), "session.send", send("next turn", "second"))
        .await
        .unwrap();
    h.step().await;
    assert_eq!(
        setups(),
        failed + 1,
        "the next send didn't call the cut's Setup again"
    );
    assert_eq!(
        h.f.runner.head(&owner(), &json!({})).await.unwrap()["first_ordinal"],
        1,
        "the cut didn't activate"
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
