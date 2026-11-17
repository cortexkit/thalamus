//! A killed server's partial reply must not block a session's later messages.
use super::*;

fn rows(rig: &Rig, native: &str) -> Vec<Value> {
    server_api(
        rig,
        "GET",
        &format!("/api/session/{native}/message?order=asc&limit=100"),
        None,
    )["data"]
        .as_array()
        .unwrap()
        .clone()
}

fn assert_unsettled(rig: &Rig, reference: &str, mid: &str) {
    rig.runner
        .store
        .snapshot(reference, |tx| {
            assert!(
                !tx.owes_output_refs_for(mid)?,
                "an abandoned reply must not owe finished-reply work"
            );
            assert!(
                tx.output_ref_descriptors(mid)?.is_empty(),
                "an abandoned reply must not have a finished-reply reference set"
            );
            Ok(())
        })
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.3.0 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_takes_a_killed_servers_abandoned_reply_before_the_next_prompt() {
    let recording = crate::opencode2::retry_observation::start().await;
    let rig = Rig::start("real-opencode2-abandoned-reply").await;
    let binding = rig.binding("ses_abandonedreply");
    let reference = binding.session_ref().unwrap();
    let run = started(
        &rig,
        &binding,
        json!({
            "prompt": "SLOW_STREAM before the server dies.", "send_id": "stream",
            "model": model(), "plan": plan(&["prefrontal-core"])
        }),
    )
    .await;
    let native = native_of(&rig, &binding);
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    let mid =
        loop {
            // Streaming text is published before OpenCode flushes its content into the row.
            if recording.rows(&native).iter().any(|row| {
                row["kind"] == "host_event" && row["event"]["type"] == "session.text.delta"
            }) {
                let reply = rows(&rig, &native)
                    .into_iter()
                    .find(|row| row["type"] == "assistant" && !row["time"]["completed"].is_number())
                    .expect("streamed output has no unfinished reply");
                break reply["id"].as_str().unwrap().to_owned();
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the model never streamed a partial reply"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        };
    rig.running.driver().bring_in(&native).await.unwrap();
    assert!(
        !rig.runner.message_stored(&reference, &mid).unwrap(),
        "the current server's reply must wait"
    );
    let pid = rig.running.server_pid().await.unwrap();
    assert!(std::process::Command::new("kill")
        .args(["-KILL", &pid.to_string()])
        .status()
        .unwrap()
        .success());
    new_server(&rig, pid).await;
    let abandoned = rows(&rig, &native)
        .into_iter()
        .find(|row| row["id"] == mid)
        .unwrap();
    assert!(
        !abandoned["time"]["completed"].is_number(),
        "the new server completed the old reply: {abandoned}"
    );
    assert!(
        abandoned["finish"].is_null() && abandoned["error"].is_null(),
        "not an abandoned streaming reply: {abandoned}"
    );

    rig.running.driver().bring_in(&native).await.unwrap();
    assert!(
        rig.runner.message_stored(&reference, &mid).unwrap(),
        "the killed server's abandoned reply was not indexed before the next prompt"
    );
    let lineage = rig.runner.session(&reference).unwrap().unwrap().lineage;
    let entry = rig
        .runner
        .store
        .snapshot(&reference, |tx| tx.entry_by_mid(&lineage, &mid))
        .unwrap()
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&entry.raw).unwrap(),
        abandoned,
        "the partial reply was not stored as it was"
    );
    assert_unsettled(&rig, &reference, &mid);
    let status = settle(&rig.runner, &binding, &run, 60).await;
    assert_eq!(status["state"], "interrupted", "{status}");
    let before = rig.captures().len();
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Answer after the server replacement.", "send_id": "later"}),
        )
        .await;
    assert_eq!(
        status["state"], "completed",
        "the later prompt was not answered: {status}"
    );
    assert!(
        rig.captures().len() > before,
        "the later prompt never reached the model"
    );
    let later = rows(&rig, &native);
    let prompt = later
        .iter()
        .find(|row| row["type"] == "user" && row["text"] == "Answer after the server replacement.")
        .unwrap();
    assert!(rig
        .runner
        .message_stored(&reference, prompt["id"].as_str().unwrap())
        .unwrap());
    // The stand-in streams forty words when SLOW_STREAM occurs anywhere in the history.
    assert!(
        later
            .iter()
            .filter(|row| row["type"] == "assistant" && row["time"]["completed"].is_number())
            .any(|row| row["id"] != mid
                && row["content"].to_string().contains("word39")
                && rig
                    .runner
                    .message_stored(&reference, row["id"].as_str().unwrap())
                    .unwrap()),
        "the later streamed answer was not indexed: {later:?}"
    );
    for _ in 0..3 {
        rig.running.driver().bring_in(&native).await.unwrap();
        let stored = rig
            .runner
            .store
            .snapshot(&reference, |tx| tx.entry_index_by_mid(&lineage, &mid))
            .unwrap()
            .unwrap();
        assert_eq!(
            (stored.ordinal, &stored.entry_digest),
            (entry.ordinal, &entry.entry_digest),
            "the abandoned reply was stored again or changed"
        );
        assert_unsettled(&rig, &reference, &mid);
    }
    let count = rig
        .store
        .with_read(|conn| {
            conn.query_row(
                "SELECT COUNT(*) FROM harness_runner_entry WHERE session_ref=?1 AND mid=?2",
                rusqlite::params![reference, mid],
                |row| row.get::<_, u64>(0),
            )
        })
        .unwrap();
    assert_eq!(count, 1, "the abandoned reply must be stored once");
    rig.running.shutdown().await;
}
