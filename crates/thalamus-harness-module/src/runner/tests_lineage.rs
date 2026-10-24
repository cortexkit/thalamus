use super::*;
use crate::bridge::shim_v4::{Batch, WindowIngest};
use crate::compaction::contract::{
    lineage::MessageRef,
    view::{CompactionView, ViewCut, ViewRange},
};

fn row(id: &str) -> Value {
    json!({"info":{"id":id,"role":"user","time":{"created":1}},"parts":[{"id":format!("{id}-text"),"type":"text","text":id}]})
}

async fn resync(f: &Fixture, values: Vec<Value>) {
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
async fn revert_below_cut_starts_at_newest_cut_at_or_below() {
    let h = compaction_tests::hosted();
    h.admit().await;
    let root = h.read().await["lineage_id"].clone();
    cut(&h, 1, 0).await;
    let mut later = row("later-user");
    later["info"]["model"] = json!({"providerID":"p","modelID":"m"});
    later["info"]["agent"] = json!("agent");
    h.f.host.push_raw(&later.to_string());
    h.f.host.push_raw(&row("later-tail").to_string());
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
}

#[tokio::test]
async fn pre_adoption_cut_runs_setup_again() {
    let h = compaction_tests::hosted();
    h.admit().await;
    h.read().await;
    *h.mc.setup.lock().unwrap() = Some(
        json!({"answer":"ready","initial":{"compaction_id":"head","version":1,"range":{"from":0,"to":0},"replacement":[]},"checkpoint":{"tag_checkpoint":40,"cut":"external-tail"}}),
    );
    let marker = json!({"info":{"id":"external-cut","role":"user"},"parts":[{"type":"compaction","tail_start_id":"external-tail"}]});
    let summary = json!({"info":{"id":"external-summary","role":"assistant","summary":true,"parentID":"external-cut","time":{"completed":1}},"parts":[{"type":"text","text":"old summary"}]});
    resync(&h.f, vec![marker, summary, row("external-tail")]).await;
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
    assert_eq!(h.read().await["messages"][0]["tags"][0]["tag"], "§41§");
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
    let rows = h.f.host.session(|session| {
        session
            .rows
            .iter()
            .map(|raw| serde_json::from_str(raw).unwrap())
            .collect()
    });
    resync(&h.f, rows).await;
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
    for n in [1_000, 20_000] {
        let f = fixture();
        f.call(&owner(), "session.send", send("hello", "first"))
            .await
            .unwrap();
        let key = owner().session_ref().unwrap();
        f.observe(&key).await;
        let session = f.runner.session(&key).unwrap().unwrap();
        let raws: Vec<_> = (1..n)
            .map(|index| row(&format!("seed-{index}")).to_string())
            .collect();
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
                            tag_rendered: false,
                        },
                        tags: &[],
                    })
                    .collect();
                tx.ingest_window(
                    &session,
                    &inputs,
                    Some(&store::window::WindowCut {
                        first_ordinal: (n - W) as u64,
                        mid: "native-cut".into(),
                        summary_mid: "native-summary".into(),
                        first_mid: format!("seed-{}", n - W),
                        digest: "a".repeat(64),
                        head: None,
                    }),
                )?;
                Ok(())
            })
            .unwrap();
        let marker = json!({"info":{"id":"native-cut","role":"user"},"parts":[{"type":"compaction","tail_start_id":format!("seed-{}",n-W)}]});
        let summary = json!({"info":{"id":"native-summary","role":"assistant","summary":true,"parentID":"native-cut","time":{"completed":1}},"parts":[{"type":"text","text":"head"}]});
        let values: Vec<_> = [marker, summary]
            .into_iter()
            .chain((n - W..n - 1).map(|index| row(&format!("seed-{index}"))))
            .collect();
        let host_reads = f.host.history_reads.load(Ordering::SeqCst);
        store::entries::take_visits();
        resync(&f, values).await;
        let head = f.runner.head(&owner(), &json!({})).await.unwrap();
        let cost = store::entries::take_visits();
        assert_eq!(head["first_ordinal"], n - W);
        assert_eq!(f.host.history_reads.load(Ordering::SeqCst), host_reads);
        assert!(cost.body_rows <= W + 8, "N={n}, W={W}: {cost:?}");
        eprintln!(
            "REVERT_COST N={n} W={W} rows_read={} host_list_reads=0",
            cost.body_rows
        );
    }
}

#[tokio::test]
async fn cut_activates_only_after_a_verified_marker() {
    let h = compaction_tests::hosted();
    h.admit().await;
    let before = h.read().await;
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
async fn cut_never_waits_for_setup_or_view_preparation() {
    let h = compaction_tests::hosted();
    h.admit().await;
    h.read().await;
    let view = h.summary_view(1, 0, true).await;
    h.deliver(&view).await;
    h.f.runner.prepare_window(&h.session_ref()).await.unwrap();
    let _guard = h.f.runner.lock(&h.session_ref()).await;
    let started = std::time::Instant::now();
    assert_eq!(
        h.f.runner.cut(&h.session_ref()).await.unwrap()["nothing"],
        true
    );
    assert!(started.elapsed() < std::time::Duration::from_millis(50));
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
    let budget = std::time::Duration::from_millis(200);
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
        assert!(h
            .f
            .runner
            .ensure_setup(&h.session_ref(), &mut failed)
            .await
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
