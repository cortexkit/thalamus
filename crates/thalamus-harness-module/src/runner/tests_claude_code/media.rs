//! A Claude Code message holding a photo, through the runner with the test playing Claude
//! Code's session file: the runner keeps that message's body in its own store when it
//! takes the message in, and keeps it there when its sweep hands every other body back to
//! the session file, so `session.media_read` serves the photo by the digest a
//! `media_refs` read names after a module restart and once the session file is gone.
use super::*;
use base64::Engine as _;

/// A 2x2 PNG, as base64.
const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAIAAAACCAIAAAD91JpzAAAAEklEQVR4nGM8ISfHwMDAxAAGAA0EAQijE05aAAAAAElFTkSuQmCC";

#[tokio::test]
async fn a_photo_is_read_from_the_store_after_a_restart_and_once_the_session_file_is_gone() {
    let mut rig = Rig::new("").await;
    // The session names where its messages live, as a launch through the runner records.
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
    let entry = &page["messages"][2];
    let reference_block = &entry["message"]["content"][1]["source"]["data"];
    let png = base64::engine::general_purpose::STANDARD
        .decode(PNG)
        .unwrap();
    let sha256 = cortexkit_role_llm_runner::content_digest::sha256_hex(&png);
    assert_eq!(reference_block["type"], "media_ref", "{page}");
    assert_eq!(reference_block["sha256"], sha256, "{page}");
    // Only the message holding the photo is kept in the runner's store.
    let lineage = session.lineage.clone();
    let held = |runner: &Arc<Runner>, mid: &str, path: &str| {
        runner
            .store
            .snapshot(&reference, |tx| tx.held_entry_value(&lineage, mid, path))
            .unwrap()
    };
    let kept = Some(Some(PNG.to_owned()));
    let mids = mids(&page);
    assert_eq!(
        held(&rig.runner, &mids[2], "$.content[1].source.data"),
        kept
    );
    assert_eq!(held(&rig.runner, &mids[0], "$.content"), None);

    let read = json!({"sha256": sha256, "offset": 0, "length": png.len()});
    let bytes = json!({"size": png.len(), "mime": "image/png", "data": PNG});
    assert_eq!(rig.call("session.media_read", read.clone()).await, bytes);
    rig.restart().await;
    rig.catch_up().await;
    // The sweep hands back to the session file every body it holds the same way; the
    // photo's stays.
    rig.runner.sweep().await;
    assert_eq!(
        held(&rig.runner, &mids[2], "$.content[1].source.data"),
        kept,
        "after the sweep"
    );
    assert_eq!(
        rig.call("session.media_read", read.clone()).await,
        bytes,
        "after a restart"
    );
    std::fs::remove_file(&rig.file).unwrap();
    assert_eq!(
        rig.call("session.media_read", read).await,
        bytes,
        "once the session file is gone"
    );
}
