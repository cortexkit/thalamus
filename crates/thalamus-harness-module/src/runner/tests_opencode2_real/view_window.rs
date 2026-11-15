use super::*;
use std::sync::atomic::Ordering;
use std::time::Duration;

/// The real host has undone the newest marker's cut, while a restored provider view
/// starts at an earlier surviving cut. Only the suffix of that earlier cut is read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.2.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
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
