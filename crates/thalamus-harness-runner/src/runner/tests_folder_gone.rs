//! Messages to a chat whose project folder isn't on this computer.
use super::*;
const FOLDER: &str = "This chat's folder isn't on this computer: ";

async fn say(rig: &stand_in::Fixture, words: &str) -> Result<Value, Refusal> {
    let sent = tests::send(words, words);
    rig.call(&stand_in::owner(), "session.send", sent).await
}

/// A chat with one answered message, and its reference.
async fn answered(rig: &stand_in::Fixture) -> String {
    say(rig, "first").await.unwrap();
    let reference = stand_in::owner().session_ref().unwrap();
    rig.handover_finished(&reference).await;
    rig.observe(&reference).await;
    rig.host.answer(&rig.host.only(), "done");
    rig.observe(&reference).await;
    reference
}

#[tokio::test]
async fn a_message_stays_with_its_sender_until_the_folder_is_back() {
    let rig = stand_in::fixture();
    let reference = answered(&rig).await;
    let folder = rig.runner.session(&reference).unwrap().unwrap();
    let folder = folder.launch.project_root;
    let history = |rig: &stand_in::Fixture| rig.runner.stored_mids(&reference).unwrap().len();
    let before = history(&rig);

    rig.runner.look_for_folders(|_| true);
    let refused = say(&rig, "second").await.unwrap_err();
    assert_eq!(refused.code, "invalid_params");
    assert_eq!(refused.message, format!("{FOLDER}{folder}"));
    let detail = json!({"field": "scope", "problem": "workdir_missing", "path": folder});
    assert_eq!(refused.detail, Some(detail));
    tests::record_runner_entry_sample(
        "refused-while-the-folder-is-gone.json",
        &json!({"code": refused.code, "message": refused.message, "detail": refused.detail}),
    );
    assert_eq!(history(&rig), before);

    // An answer that got lost is asked for again, and is still the first message's.
    let again = say(&rig, "first").await.unwrap();
    assert_eq!(again["run_id"], say(&rig, "first").await.unwrap()["run_id"]);

    // The same message goes out once the folder is there: nothing of the refusal was kept.
    rig.runner.look_for_folders(|_| false);
    assert!(say(&rig, "second").await.unwrap()["run_id"].is_string());
    rig.handover_finished(&reference).await;
    rig.observe(&reference).await;
    assert_eq!(history(&rig), before + 1);
}

/// The turn started in the folder, so what the person adds to it still goes out. A message that
/// waits for the next turn, ends this one or may find no place in it doesn't.
#[tokio::test]
async fn only_a_message_that_joins_the_running_turn_goes_out_without_the_folder() {
    let rig = stand_in::fixture();
    let first = say(&rig, "first").await.unwrap();
    let reference = stand_in::owner().session_ref().unwrap();
    rig.handover_finished(&reference).await;
    rig.observe(&reference).await;
    rig.runner.look_for_folders(|_| true);
    let sends = || {
        let sends = rig
            .runner
            .store
            .read(&reference, |tx| tx.sends::<SendRecord>());
        sends.unwrap().len()
    };
    let before = sends();
    let may_ride = json!(["tool_result", "idle_start"]);
    for delivery in [json!("queue"), json!("interrupt"), may_ride] {
        let mut later = tests::send("later", &delivery.to_string());
        later["delivery"] = delivery.clone();
        let refused = rig.call(&stand_in::owner(), "session.send", later).await;
        let refused = refused.unwrap_err();
        assert!(
            refused.message.starts_with(FOLDER),
            "{delivery}: {refused:?}"
        );
    }
    assert_eq!(sends(), before);
    assert!(rig
        .host
        .session(|session| session.busy && session.interrupts == 0));
    let joins = json!({"prompt": "second", "send_id": "second", "delivery": "steer"});
    let joined = rig.call(&stand_in::owner(), "session.send", joins).await;
    assert_eq!(joined.unwrap()["run_id"], first["run_id"]);
}

#[test]
fn only_a_folder_that_is_not_there_is_gone() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("file"), "").unwrap();
    let cases = [
        ("project", true),
        ("file/project", true),
        ("file", true),
        ("", false),
    ];
    for (folder, gone) in cases {
        let folder = dir.path().join(folder);
        let looked = send::folder::not_there(folder.to_str().unwrap());
        assert_eq!(looked, gone, "{folder:?}");
    }
}
