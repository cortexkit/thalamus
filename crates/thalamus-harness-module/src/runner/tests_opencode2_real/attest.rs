//! Citations of OpenCode 2 user rows on a real OpenCode 2.3.0 server, with the loopback
//! stand-in model. An OpenCode 2 user row has neither `parts` nor `content`: the model
//! sees the text of each skill attached to it, then the row's own text, then its files,
//! which is the order `opencode_v2_projected_content` lists them in. A `tag_read` answer's
//! `part` indexes that list, so a reader resolves it against the projection.
//!
//! With `THALAMUS_OC2_ATTEST_SAMPLES` naming a folder, the test writes each request it
//! made and the reply's exact bytes there, as the reader samples published in
//! `test-vectors/opencode2-attest-v1`.
use super::*;
use cortexkit_role_llm_runner::serializer_profile::opencode_v2_projected_content;

/// The session the samples come from. Its id is the imported session's, so it is fixed.
const SESSION: &str = "ses_attestuserrows01";
const SKILL_WORDS: &str = "ATTEST_SKILL synthetic skill instructions.";
const AFTER_SKILL_WORDS: &str = "ATTEST_AFTER_SKILL the row's own words.";
const TEXT_ONLY_WORDS: &str = "ATTEST_TEXT_ONLY plain words.";
const PHOTO_WORDS: &str = "ATTEST_WITH_PHOTO look at this photo.";
const APP_TEXT_WORDS: &str = "ATTEST_APP_TEXT the person's words from the app.";
const APP_TEXT_ID: &str = "app-message-text-1";
const APP_PHOTO_WORDS: &str = "ATTEST_APP_PHOTO the person's photo from the app.";
const APP_PHOTO_ID: &str = "app-message-photo-1";

/// Write `body` as sample `name` when a folder is named, refusing personal data first.
fn record(name: &str, body: &str) {
    let Some(folder) = std::env::var_os("THALAMUS_OC2_ATTEST_SAMPLES") else {
        return;
    };
    let found = crate::runner::tests_claude_code_real::pages::private(body).or_else(|| {
        ["/tmp/", "/run/"]
            .into_iter()
            .find(|folder| body.contains(folder))
            .map(str::to_owned)
    });
    assert!(found.is_none(), "personal data in {name}: {found:?}");
    let folder = std::path::PathBuf::from(folder);
    std::fs::create_dir_all(&folder).unwrap();
    std::fs::write(folder.join(name), body).unwrap();
}

/// A dispatch of `method` with `params`, as the request's bytes and the reply's.
async fn exchange(
    rig: &Rig,
    binding: &super::super::Binding,
    method: &str,
    params: Value,
) -> (String, String) {
    let request = json!({"method": method, "params": params}).to_string();
    let reply = rig
        .runner
        .dispatch(binding, request.as_bytes())
        .await
        .unwrap_or_else(|refusal| panic!("{method} refused: {refusal:?}"));
    (request, reply)
}

/// Five user rows, each cited by the number shown on its own text: one with text only,
/// one with a photo attached (the text is part 0, before the file), one with a skill
/// whose text the model sees before the row's own (the row's text is part 1), and a
/// person's text and a person's photo sent from their app through Occipital.
///
/// OpenCode 2.3.0 writes a skill into a user row only for a prompt that attaches a skill
/// its registry holds; a module-launched server finds no skill folders, so the skill row
/// is put on the server through its own session import, which decodes it as the stored
/// user row it keeps. The first two rows are the runner's own sends, made as the session's
/// owner (`prefrontal-core`), the last two a person's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.3.0 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_attest_cites_user_rows_by_their_projected_part() {
    use base64::Engine;
    let mc = Arc::new(super::super::test_providers::Mc::default());
    let rig = Rig::start_with("real-opencode2-attest", Some(mc)).await;
    let binding = rig.binding(SESSION);
    let reference = binding.session_ref().unwrap();
    let mut managed = plan(&["aft", "prefrontal-core"]);
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    // Occipital may start a turn on the idle session for the person, as the apps do.
    managed["senders"] = json!([{"module": "occipital", "idle_start": true, "person": true}]);

    // The skill row, in the shape OpenCode 2.3.0's prompt gives it: the skill's id and
    // name, and the text the skill prepared for the model.
    let created = 1_780_000_000_000u64;
    let skill_mid = format!("msg_{:012x}ATTESTSKILL01", created * 0x1000);
    let skill_row = json!({"id": skill_mid, "type": "user", "text": AFTER_SKILL_WORDS,
        "skills": [{"id": "attest-fixture", "name": "attest-fixture", "text": SKILL_WORDS}],
        "time": {"created": created}});
    let mut info = server_api(
        &rig,
        "POST",
        "/api/session",
        Some(&json!({"location": {"directory": rig.root.join(format!("project-{SESSION}"))}})),
    )["data"]
        .clone();
    info["id"] = json!(SESSION);
    // The same agent and model `harness.host_start` is given below, so starting the
    // session writes no agent-switch or model-switch rows into its history.
    info["agent"] = json!("build");
    info["model"] = json!({"providerID": "probe", "id": "probe"});
    let imported = server_api(
        &rig,
        "POST",
        "/api/experimental/session/import",
        Some(&json!({"info": info, "messages": [skill_row]})),
    );
    assert_eq!(imported["data"]["id"], json!(SESSION), "{imported}");
    let started = rig
        .call(
            &binding,
            "harness.host_start",
            json!({"send_id": "attest-start", "plan": managed, "model": model()}),
        )
        .await;
    assert_eq!(started["started"], true, "{started}");
    rig.call(
        &binding,
        "session.adopt",
        json!({"send_id": "attest-adopt", "plan": managed}),
    )
    .await;

    let status = rig
        .turn(
            &binding,
            json!({"prompt": TEXT_ONLY_WORDS, "send_id": "attest-text"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let png = base64::engine::general_purpose::STANDARD
        .decode(PNG)
        .unwrap();
    let photo_upload = upload(&rig, &binding, &png).await;
    let status = rig
        .turn(
            &binding,
            json!({"prompt": PHOTO_WORDS, "send_id": "attest-photo",
                "content": [{"type": "upload", "upload_id": photo_upload}]}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    // The person's words arrive from their app through Occipital, with the app's own
    // message id, as on a phone: the upload and the send are both Occipital's.
    let mut phone = binding.clone();
    phone.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "occipital".into(),
    });
    let app_upload = upload(&rig, &phone, &png).await;
    for (send_id, client_message_id, send) in [
        ("app-text", APP_TEXT_ID, json!({"prompt": APP_TEXT_WORDS})),
        (
            "app-photo",
            APP_PHOTO_ID,
            json!({"prompt": APP_PHOTO_WORDS,
                "content": [{"type": "upload", "upload_id": app_upload}]}),
        ),
    ] {
        let mut send = send;
        send["send_id"] = json!(send_id);
        send["client_message_id"] = json!(client_message_id);
        send["delivery"] = json!(["idle_start"]);
        let run_id = loop {
            let reply = rig.call(&phone, "session.send", send.clone()).await;
            if !reply["run_id"].is_null() {
                break reply["run_id"].clone();
            }
            tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        };
        let status = settle(&rig.runner, &binding, &run_id, 120).await;
        assert_eq!(status["state"], "completed", "{send_id}: {status}");
    }
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "TOOL_TURN cite the rows.", "send_id": "attest-cite"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");

    let facts = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50, "include_display_facts": true}),
        )
        .await;
    // The numbers the runner gives each row's parts, as the session's compaction provider
    // reads them: the record of shown numbers is written only by a request that asks the
    // module, so it may not hold them yet.
    let mut provider = binding.clone();
    provider.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    let numbered = rig
        .call(
            &provider,
            "session.entries",
            json!({"select": {"by": "after"}, "detail": "full"}),
        )
        .await;
    let cited = rig
        .captures()
        .into_iter()
        .find(|request| {
            request["body"]["messages"]
                .to_string()
                .contains("TOOL_TURN cite the rows.")
        })
        .expect("the citing turn's request");
    let call_key: String = rig
        .store
        .with_read(|conn| {
            conn.query_row(
                "SELECT call_key FROM harness_runner_tool_call WHERE session_ref=?1 ORDER BY changed_at",
                [&reference],
                |row| row.get(0),
            )
        })
        .unwrap();

    for (case, words, part, parts, app) in [
        ("text-only", TEXT_ONLY_WORDS, 0usize, vec!["text"], None),
        (
            "text-and-photo",
            PHOTO_WORDS,
            0,
            vec!["text", "file:0"],
            None,
        ),
        (
            "skill-then-text",
            AFTER_SKILL_WORDS,
            1,
            vec!["skill:0", "text"],
            None,
        ),
        (
            "app-text-only",
            APP_TEXT_WORDS,
            0,
            vec!["text"],
            Some(APP_TEXT_ID),
        ),
        (
            "app-text-and-photo",
            APP_PHOTO_WORDS,
            0,
            vec!["text", "file:0"],
            Some(APP_PHOTO_ID),
        ),
    ] {
        let entry = facts["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["role"] == "user" && entry["message"]["text"] == words)
            .cloned()
            .unwrap_or_else(|| panic!("{case}: no entry: {facts}"));
        assert_eq!(entry["message"]["type"], "user", "{case}: {entry}");
        assert!(
            entry["message"].get("parts").is_none() && entry["message"].get("content").is_none(),
            "{case}: a user row has neither parts nor content: {entry}"
        );
        let mid = entry["mid"].as_str().unwrap();
        let numbered_entry = numbered["entries"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|numbered| numbered["mid"] == mid)
            .unwrap_or_else(|| panic!("{case}: never numbered: {numbered}"));
        let ids: Vec<&str> = numbered_entry["parts"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|part| part["id"].as_str())
            .collect();
        assert_eq!(ids, parts, "{case}: {numbered_entry}");
        let tag = numbered_entry["parts"]
            .as_array()
            .unwrap()
            .iter()
            .find(|part| part["id"] == "text")
            .and_then(|part| part["tag"].as_u64())
            .unwrap_or_else(|| panic!("{case}: the text has no number: {numbered_entry}"));
        assert!(
            cited["body"]["messages"]
                .to_string()
                .contains(&format!("\u{a7}{tag}\u{a7}")),
            "{case}: the citing request didn't show number {tag}: {cited}"
        );

        let (tag_request, tag_reply) = exchange(
            &rig,
            &binding,
            "session.read",
            json!({"tag": tag, "call_key": call_key}),
        )
        .await;
        let answer: Value = serde_json::from_str(&tag_reply).unwrap();
        assert_eq!(answer["part"], part, "{case}: {answer}");
        assert_eq!(answer["entry"], entry, "{case}: {answer}");
        // The reader's resolution: the projection's unit at `part` is the row's own text.
        let units = opencode_v2_projected_content(&answer["entry"]["message"])
            .unwrap_or_else(|error| panic!("{case}: {error:?}"));
        assert_eq!(
            units[part],
            json!({"type": "text", "text": words}),
            "{case}: {units}"
        );
        if case == "skill-then-text" {
            assert_eq!(
                units[0],
                json!({"type": "text", "text": SKILL_WORDS}),
                "{units}"
            );
            assert_eq!(answer["entry"]["message"]["skills"][0]["text"], SKILL_WORDS);
        }
        if case.ends_with("text-and-photo") {
            assert_eq!(units.as_array().unwrap().len(), 2, "{case}: {units}");
            assert_eq!(
                answer["entry"]["message"]["files"]
                    .as_array()
                    .unwrap()
                    .len(),
                1
            );
        }

        let (read_request, read_reply) = exchange(
            &rig,
            &binding,
            "session.read",
            json!({"from_ordinal": entry["ordinal"], "limit": 1, "include_display_facts": true}),
        )
        .await;
        let read: Value = serde_json::from_str(&read_reply).unwrap();
        assert_eq!(read["messages"][0], answer["entry"], "{case}: {read}");
        // A person's message through the apps names Occipital as its sender and carries
        // the app's message id; the runner's own sends name the plan's sender and carry
        // none.
        let read_entry = &read["messages"][0];
        match app {
            Some(client_message_id) => {
                assert_eq!(read_entry["sender"], "occipital", "{case}: {read_entry}");
                assert_eq!(
                    read_entry["client_message_id"], client_message_id,
                    "{case}: {read_entry}"
                );
            }
            None => assert!(
                read_entry.get("client_message_id").is_none(),
                "{case}: {read_entry}"
            ),
        }

        record(&format!("{case}.tag-read.request.json"), &tag_request);
        record(&format!("{case}.tag-read.reply.json"), &tag_reply);
        record(&format!("{case}.read.request.json"), &read_request);
        record(&format!("{case}.read.reply.json"), &read_reply);
    }
    rig.running.shutdown().await;
}
