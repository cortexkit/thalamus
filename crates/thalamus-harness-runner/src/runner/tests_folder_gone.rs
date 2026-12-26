//! Messages to a chat whose project folder isn't on this computer.
use super::*;
use std::sync::atomic::Ordering::SeqCst;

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

    rig.host.folder_gone.store(true, SeqCst);
    let refused = say(&rig, "second").await.unwrap_err();
    assert_eq!(refused.code, "invalid_params");
    assert_eq!(refused.message, format!("{FOLDER}{folder}"));
    let detail = json!({"field": "scope", "problem": "workdir_missing", "path": folder});
    assert_eq!(refused.detail, Some(detail));
    assert_eq!(history(&rig), before);

    // An answer that got lost is asked for again, and is still the first message's.
    let again = say(&rig, "first").await.unwrap();
    assert_eq!(again["run_id"], say(&rig, "first").await.unwrap()["run_id"]);

    // The same message goes out once the folder is there: nothing of the refusal was kept.
    rig.host.folder_gone.store(false, SeqCst);
    assert!(say(&rig, "second").await.unwrap()["run_id"].is_string());
    rig.handover_finished(&reference).await;
    rig.observe(&reference).await;
    assert_eq!(history(&rig), before + 1);
}

/// The turn started in the folder, so what the person adds to it still goes out.
#[tokio::test]
async fn a_message_joins_a_turn_that_runs_when_the_folder_goes() {
    let rig = stand_in::fixture();
    say(&rig, "first").await.unwrap();
    let reference = stand_in::owner().session_ref().unwrap();
    rig.handover_finished(&reference).await;
    rig.observe(&reference).await;
    rig.host.folder_gone.store(true, SeqCst);
    say(&rig, "second").await.unwrap();
}

#[tokio::test]
async fn only_a_folder_that_is_not_there_is_gone() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("file"), "").unwrap();
    for (folder, gone) in [("project", true), ("file/project", true), ("", false)] {
        let folder = dir.path().join(folder);
        let looked = host::folder_is_gone(folder.to_str().unwrap()).await;
        assert_eq!(looked, gone, "{folder:?}");
    }
}
