//! A Claude Code message holding a photo, through the runner with the test playing Claude
//! Code's session file. The runner keeps no copy of the message: `session.media_read`
//! takes the photo's bytes from the session file, as every read of the message does, also
//! after a module restart. Once the file is gone the photo is unreadable exactly as the
//! session's text is, refused with the same reading error.
use super::*;
use base64::Engine as _;
use serde_json::json;

/// A 2x2 PNG, as base64.
const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAIAAAACCAIAAAD91JpzAAAAEklEQVR4nGM8ISfHwMDAxAAGAA0EAQijE05aAAAAAElFTkSuQmCC";

#[tokio::test]
async fn claude_code_plain_media_refs_keep_the_inline_tool_output() {
    let rig = Rig::new("").await;
    let image = json!({"type": "image", "source": {
        "type": "base64", "media_type": "image/png", "data": PNG
    }});
    let photo = json!({"role": "user", "content": [{"type": "text", "text": "Look."}, image]});
    let call = json!({"role": "assistant", "content": [
        {"type": "tool_use", "id": "toolu_shot", "name": "shot", "input": {}}
    ]});
    let result = json!({"role": "user", "content": [
        {"type": "tool_result", "tool_use_id": "toolu_shot", "content": [
            {"type": "text", "text": "before"}, image, {"type": "text", "text": "after"}
        ]}
    ]});
    rig.append(&[
        blob(&photo),
        blob(&call),
        blob(&result),
        request("r0", None, 0, &[&photo, &call, &result]),
    ]);
    rig.catch_up().await;

    let inline = rig.call("session.read", json!({"media": "inline"})).await;
    let plain = rig
        .call("session.read", json!({"media": "media_refs"}))
        .await;
    let opted_in = rig
        .call(
            "session.read",
            json!({"media": "media_refs", "tool_media": "refs"}),
        )
        .await;

    let photo = &plain["messages"][0]["message"]["content"][1]["source"]["data"];
    assert_eq!(photo["type"], "media_ref");
    let output = |page: &Value| page["messages"][2]["message"]["content"][0]["content"].clone();
    let shown = output(&inline);
    assert!(shown[0]["text"]
        .as_str()
        .unwrap()
        .contains("reason=not_requested"));
    assert_eq!(output(&plain).to_string(), shown.to_string());
    assert_eq!(&output(&opted_in)[1]["source"]["data"], photo);
}

#[tokio::test]
async fn a_photo_is_read_from_the_session_file_and_refused_like_any_read_once_it_is_gone() {
    let mut rig = Rig::new("").await;
    // The session names where its messages live, as a launch through the runner records,
    // so the runner's sweep treats its bodies as it does in a running module.
    let reference = rig.reference();
    let mut session = rig.runner.session(&reference).unwrap().unwrap();
    session.content = rig
        .runner
        .store
        .snapshot(&reference, |tx| tx.content_locator())
        .unwrap();
    assert!(session.content.is_some());
    rig.runner
        .store
        .write(&reference, |tx| tx.put_session(&session, 1_000_000))
        .unwrap();

    let first = says("user", "first");
    let answer = says("assistant", "Seen.");
    let photo = json!({"role": "user", "content": [
        {"type": "text", "text": "Look."},
        {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": PNG}}
    ]});
    rig.append(&[
        blob(&first),
        blob(&answer),
        blob(&photo),
        request("r0", None, 0, &[&first, &answer, &photo]),
    ]);
    rig.catch_up().await;

    let page = rig
        .call(
            "session.read",
            json!({"from_ordinal": 1, "limit": 10, "media": "media_refs"}),
        )
        .await;
    let reference_block = &page["messages"][2]["message"]["content"][1]["source"]["data"];
    let png = base64::engine::general_purpose::STANDARD
        .decode(PNG)
        .unwrap();
    let sha256 = cortexkit_role_llm_runner::content_digest::sha256_hex(&png);
    assert_eq!(reference_block["type"], "media_ref", "{page}");
    assert_eq!(reference_block["sha256"], sha256, "{page}");
    // The runner holds none of the session's message bodies, the photo's included.
    let lineage = session.lineage.clone();
    let mids = mids(&page);
    let none_held = |runner: &Arc<Runner>, when: &str| {
        for mid in &mids {
            let held = runner
                .store
                .snapshot(&reference, |tx| tx.held_entry_value(&lineage, mid, "$"))
                .unwrap();
            assert_eq!(held, None, "{when}: the runner holds {mid}'s body");
        }
    };
    none_held(&rig.runner, "once taken in");

    let read = json!({"sha256": sha256, "offset": 0, "length": png.len()});
    let bytes = json!({"size": png.len(), "mime": "image/png", "data": PNG});
    assert_eq!(rig.call("session.media_read", read.clone()).await, bytes);
    rig.restart().await;
    rig.catch_up().await;
    rig.runner.sweep().await;
    none_held(&rig.runner, "after a restart and a sweep");
    assert_eq!(
        rig.call("session.media_read", read.clone()).await,
        bytes,
        "after a restart"
    );

    std::fs::remove_file(&rig.file).unwrap();
    let refused = |method: &'static str, params: Value| {
        let runner = rig.runner.clone();
        let binding = rig.binding.clone();
        async move {
            let body = serde_json::to_vec(&json!({"method": method, "params": params})).unwrap();
            runner
                .dispatch(&binding, &body)
                .await
                .expect_err(&format!("{method} was answered without the session file"))
        }
    };
    let media = refused("session.media_read", read).await;
    let text = refused("session.read", json!({"from_ordinal": 1, "limit": 10})).await;
    assert_eq!(
        (&media.code, &media.message),
        (&text.code, &text.message),
        "the photo and the session's text are refused alike"
    );
}
