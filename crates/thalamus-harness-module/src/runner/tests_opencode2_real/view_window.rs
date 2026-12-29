use super::*;
use std::sync::atomic::Ordering;
use std::time::Duration;

/// The real host has undone the newest marker's cut, while a restored provider view
/// starts at an earlier surviving cut. Only the suffix of that earlier cut is read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_undo_view_reopens_an_earlier_cut_without_a_whole_read() {
    use crate::logging::tests::Lines;
    use crate::neutral::views::WindowBase;

    let (lines, _guard) = Lines::of(&["whole transcript read"]);
    use cortexkit_role_compaction::view::{Edit, EditOp, View};

    let mc = Arc::new(super::super::test_providers::Mc::default());
    let rig = Rig::start_with("real-opencode2-earlier-cut", Some(mc)).await;
    let binding = rig.binding("ses_earliercut");
    let mut managed = plan(&["prefrontal-core"]);
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    for n in 0..4 {
        let mut params =
            json!({"prompt": format!("Question {n}."), "send_id": format!("earlier-{n}")});
        if n == 0 {
            params["model"] = model();
            params["plan"] = managed.clone();
        }
        let status = rig.turn(&binding, params).await;
        assert_eq!(status["state"], "completed", "{status}");
    }
    let reference = binding.session_ref().unwrap();
    let session = rig.runner.session(&reference).unwrap().unwrap();
    let native = session.host.as_ref().unwrap().native_id.0.clone();
    let (_, all, _) = rig
        .runner
        .whole_transcript(&reference, &session)
        .await
        .unwrap();
    assert_eq!(all.len(), 8, "four real turns: {all:?}");
    let through = all[1].mid.clone();
    let old_base = WindowBase {
        through: all[5].mid.clone(),
        ordinal: all[5].ordinal,
        checkpoint: all[..6]
            .iter()
            .flat_map(|e| &e.parts)
            .filter_map(|p| p.tag)
            .max()
            .unwrap(),
    };
    server_api(
        &rig,
        "POST",
        &format!("/api/session/{native}/revert/stage"),
        Some(&json!({"messageID": all[4].mid})),
    );
    server_api(
        &rig,
        "POST",
        &format!("/api/session/{native}/revert/commit"),
        None,
    );
    rig.running.host().bring_in(&native).await.unwrap();
    // Wait for the undo's notices before isolating the read under the restored view.
    let mut reads = rig.runner.transcript_reads.load(Ordering::Relaxed);
    let settled_by = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let now = rig.runner.transcript_reads.load(Ordering::Relaxed);
        if reads == now {
            break;
        }
        assert!(
            std::time::Instant::now() < settled_by,
            "undo notices did not settle"
        );
        reads = now;
    }
    let session = rig.runner.session(&reference).unwrap().unwrap();
    let (_, all, _) = rig
        .runner
        .whole_transcript(&reference, &session)
        .await
        .unwrap();
    assert_eq!(all.len(), 4, "the real undo removed the newer cut");
    let compaction = rig.runner.compaction().unwrap();
    let mut stored = compaction
        .sessions
        .store_for_test()
        .load(&reference)
        .unwrap();
    // Persist the post-undo mismatch explicitly: notice scheduling may otherwise
    // have already cleared the old base before the provider's replacement arrives.
    let views = Arc::make_mut(&mut stored.views);
    views.applied = Some(View::seal(1, vec![Edit::new(1, EditOp::Cut { through })]));
    views.pending = None;
    views.base = Some(old_base);
    compaction
        .sessions
        .store_for_test()
        .put(&reference, &stored)
        .unwrap();
    lines.taken();
    let reads = rig.runner.transcript_reads.load(Ordering::Relaxed);
    let (entries, base) = rig
        .runner
        .compaction_entries(&reference, &session)
        .await
        .unwrap();
    assert_eq!(entries, all[2..]);
    assert_eq!(
        base.unwrap().checkpoint,
        all[..2]
            .iter()
            .flat_map(|e| &e.parts)
            .filter_map(|p| p.tag)
            .max()
            .unwrap()
    );
    assert_eq!(
        rig.runner.transcript_reads.load(Ordering::Relaxed) - reads,
        1
    );
    assert!(
        lines.taken().is_empty(),
        "the earlier cut read the whole transcript"
    );
    rig.running.shutdown().await;
}

/// A person undoes turns behind the applied view's cut on a real OpenCode 2 host. The
/// runner never reads the session from its start for it: the provider's notice reports
/// the change and the view refused, naming the cut, and the next view the provider hands
/// over applies at the next turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_an_undo_behind_the_cut_refuses_the_view_and_the_next_view_applies() {
    use cortexkit_role_compaction::read::Role;
    use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};

    let mc = Arc::new(super::super::test_providers::Mc::default());
    let rig = Rig::start_with("real-opencode2-undo-behind-cut", Some(mc.clone())).await;
    let binding = rig.binding("ses_undobehindcut");
    let mut managed = plan(&["prefrontal-core"]);
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    for n in 0..4 {
        let mut params =
            json!({"prompt": format!("Question {n}."), "send_id": format!("behind-{n}")});
        if n == 0 {
            params["model"] = model();
            params["plan"] = managed.clone();
        }
        let status = rig.turn(&binding, params).await;
        assert_eq!(status["state"], "completed", "{status}");
    }
    let mut provider = binding.clone();
    provider.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    let call = |method: &'static str, params: Value| {
        let runner = rig.runner.clone();
        let provider = provider.clone();
        async move {
            let body = json!({"method": method, "params": params}).to_string();
            runner
                .dispatch(&provider, body.as_bytes())
                .await
                .map(|text| serde_json::from_str::<Value>(&text).unwrap())
                .unwrap_or_else(|refusal| panic!("{method} refused: {refusal:?}"))
        }
    };
    let view = |version: u64, through: &str| {
        View::seal(
            version,
            vec![
                Edit::new(
                    version,
                    EditOp::Insert {
                        at: InsertAt::Start,
                        message: InsertedMessage::new("head", Role::User, vec!["summary".into()]),
                    },
                ),
                Edit::new(
                    version,
                    EditOp::Cut {
                        through: through.to_owned(),
                    },
                ),
            ],
        )
    };
    let reference = binding.session_ref().unwrap();
    let session = rig.runner.session(&reference).unwrap().unwrap();
    let native = session.host.as_ref().unwrap().native_id.0.clone();
    let (_, all, _) = rig
        .runner
        .whole_transcript(&reference, &session)
        .await
        .unwrap();
    assert_eq!(all.len(), 8, "four real turns: {all:?}");
    let cut = all[5].clone();
    let accepted = call("session.apply_view", json!({"view": view(1, &cut.mid)})).await;
    assert_eq!(accepted["answer"], "accepted", "{accepted}");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "After the view.", "send_id": "behind-4"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let compaction = rig.runner.compaction().unwrap();
    let stored = compaction
        .sessions
        .store_for_test()
        .load(&reference)
        .unwrap();
    assert_eq!(
        stored.views.base.as_ref().map(|base| base.through.as_str()),
        Some(cut.mid.as_str()),
        "the view's window"
    );
    let from_start = rig
        .runner
        .transcript_reads_from_start
        .load(Ordering::Relaxed);
    // The person undoes from the message before the cut on: the cut's message goes too.
    let staged = server_api(
        &rig,
        "POST",
        &format!("/api/session/{native}/revert/stage"),
        Some(&json!({"messageID": all[4].mid})),
    );
    assert!(staged.get("data").is_some(), "undo stage: {staged}");
    let committed = server_api(
        &rig,
        "POST",
        &format!("/api/session/{native}/revert/commit"),
        None,
    );
    assert!(committed.is_null(), "undo commit: {committed}");
    rig.running.host().bring_in(&native).await.unwrap();
    let refused = |mc: &super::super::test_providers::Mc| {
        mc.calls_to("compaction.notice")
            .into_iter()
            .map(|call| call["params"].clone())
            .find(|notice| {
                notice["events"]
                    .as_array()
                    .is_some_and(|events| events.iter().any(|e| e["event"] == "view_refused"))
            })
    };
    let settled_by = std::time::Instant::now() + Duration::from_secs(30);
    let notice = loop {
        if let Some(notice) = refused(&mc) {
            break notice;
        }
        assert!(
            std::time::Instant::now() < settled_by,
            "no notice refused the view: {:?}",
            mc.calls_to("compaction.notice")
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    };
    let events = notice["events"].as_array().unwrap();
    let changed = events
        .iter()
        .find(|event| event["event"] == "transcript_changed")
        .unwrap_or_else(|| panic!("no transcript_changed: {notice}"));
    assert!(
        changed["from_ordinal"].as_u64().unwrap() <= cut.ordinal,
        "{notice}"
    );
    let view_refused = events
        .iter()
        .find(|event| event["event"] == "view_refused")
        .unwrap();
    assert_eq!(view_refused["version"], 1, "{notice}");
    assert_eq!(
        view_refused["refusal"],
        json!({"code": "unknown_message", "mid": cut.mid}),
        "{notice}"
    );
    // The provider rebuilds and hands over its next view, which the next turn applies.
    let accepted = call("session.apply_view", json!({"view": view(2, &all[1].mid)})).await;
    assert_eq!(accepted["answer"], "accepted", "{accepted}");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "After the undo.", "send_id": "behind-5"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let applied = call("session.applied_view", json!({})).await;
    assert_eq!(applied["view"]["version"], 2, "{applied}");
    assert_eq!(
        rig.runner
            .transcript_reads_from_start
            .load(Ordering::Relaxed),
        from_start,
        "a read listed the session from its start after its first cut"
    );
    rig.running.shutdown().await;
}
