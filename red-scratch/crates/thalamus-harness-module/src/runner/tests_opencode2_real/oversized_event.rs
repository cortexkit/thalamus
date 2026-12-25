use super::*;
use crate::sqlite_integer::read_u64;
use std::time::Duration;

fn passes(native: &str) -> u64 {
    crate::opencode2::driver::DRIVER_PASSES
        .lock()
        .unwrap()
        .get(native)
        .copied()
        .unwrap_or_default()
}

/// A person can send more text than the holder can forward on its control line.
/// Recover that session without scheduling the idle sessions sharing the same server.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_an_oversized_person_message_only_wakes_its_session() {
    let rig = Rig::start("real-opencode2-oversized-person").await;
    let mut managed = plan(&["aft", "prefrontal-core"]);
    managed["senders"] = json!([{"module": "phone-sender", "idle_start": true, "person": true}]);
    let mut sessions = Vec::new();
    for n in 0..4 {
        let binding = rig.binding(&format!("ses_oversizeidle{n:03}"));
        let first = rig.turn(&binding, json!({
            "prompt": "First turn.", "send_id": "initial", "model": wide_model(), "plan": managed,
        })).await;
        assert_eq!(first["state"], "completed", "{first}");
        let reference = binding.session_ref().unwrap();
        let native = rig
            .runner
            .session(&reference)
            .unwrap()
            .unwrap()
            .host
            .unwrap()
            .native_id
            .0;
        sessions.push((binding, reference, native));
    }
    // Let each initial turn's settling pass finish before measuring autonomous wakes.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let before: Vec<_> = sessions
        .iter()
        .map(|(_, _, native)| passes(native))
        .collect();
    let (binding, reference, native) = &sessions[0];
    let mut phone = binding.clone();
    phone.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "phone-sender".into(),
    });
    let text = format!("OVERSIZED_PERSON_WORDS {}", "x".repeat((1 << 20) + 4096));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
    let run_id = loop {
        let sent = rig.call(&phone, "session.send", json!({
            "prompt": text, "send_id": "large-person", "client_message_id": "app-large-person",
            "delivery": ["idle_start"],
        })).await;
        if !sent["run_id"].is_null() {
            break sent["run_id"].clone();
        }
        assert_eq!(sent["state"], "pending", "{sent}");
        assert!(
            tokio::time::Instant::now() < deadline,
            "no person run started: {sent}"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    };
    let done = settle(&rig.runner, binding, &run_id, 120).await;
    assert_eq!(done["state"], "completed", "{done}");
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(
        passes(native) > before[0],
        "the oversized message never woke its session"
    );
    for ((_, _, idle), before) in sessions.iter().zip(before).skip(1) {
        assert_eq!(
            passes(idle),
            before,
            "oversized event woke idle session {idle}"
        );
    }

    // Require evidence from the real holder, not merely a large request whose SSE
    // happened to fit the bound. No oversized event in this rig may lose its scope.
    let log = std::fs::read_to_string(thalamus_holder::record::holder_log_path(
        &thalamus_holder::holders_dir(&rig.root),
        crate::opencode2::held::HOST_ID,
    ))
    .unwrap();
    let notices: Vec<_> = log
        .lines()
        .filter(|line| line.contains("holder_event_too_large:"))
        .collect();
    assert!(
        !notices.is_empty(),
        "the real holder never discarded an oversized event"
    );
    for notice in notices {
        assert!(notice.contains(&format!("session={native};")), "{notice}");
    }

    // Hydrate indexed entries and check their intake digests, rather than the
    // size-limited rendered session.read response.
    let lineage = rig.runner.session(reference).unwrap().unwrap().lineage;
    let (_, entries) = rig
        .runner
        .store
        .entries_later(reference, false, |tx| {
            Ok(((), tx.full_entry_index(&lineage)?.entries))
        })
        .await
        .unwrap();
    let person: Vec<_> = entries
        .iter()
        .filter(|entry| entry.role == "user" && entry.raw.contains("OVERSIZED_PERSON_WORDS"))
        .collect();
    assert_eq!(
        person.len(),
        1,
        "the person's message must appear exactly once"
    );
    assert!(
        person[0].raw.contains(&text),
        "the person's text was truncated"
    );
    let mid = &person[0].mid;
    let count = rig
        .store
        .with_read(|conn| {
            conn.query_row(
                "SELECT COUNT(*) FROM harness_runner_entry WHERE session_ref=?1 AND mid=?2",
                rusqlite::params![reference, mid],
                |row| read_u64(row, 0),
            )
        })
        .unwrap();
    assert_eq!(
        count, 1,
        "catch-up stored the person's message more than once"
    );
    rig.running.shutdown().await;
}
