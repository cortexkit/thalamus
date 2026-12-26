use crate::runner::{
    host::OPENCODE2,
    import::view::tests::{start, view, InstalledChat},
    send, Binding, Refusal,
};
use serde_json::{json, Value};

/// Where the fixture installs its chat.
const OLD: &str = "/tmp/project";
const NEW: &str = "/made-up/renamed project";
const MODEL: &str = "claude-sonnet-5";

/// An imported chat that waits for its first start.
async fn waiting() -> InstalledChat {
    let chat = InstalledChat::new(OPENCODE2);
    chat.stage("view", view(vec![]), 42).await.unwrap();
    assert_eq!(installed_in(&chat), OLD);
    chat
}

fn installed_in(chat: &InstalledChat) -> String {
    let read = |conn: &rusqlite::Connection| {
        conn.query_row(
            "SELECT folder FROM thalamus_import_installed WHERE session_ref_new=?1",
            [&chat.reference],
            |row| row.get(0),
        )
    };
    chat.f.store.with_read(read).unwrap()
}

fn install_in(chat: &InstalledChat, folder: &str) {
    let write = |tx: &rusqlite::Transaction<'_>| {
        tx.execute("UPDATE thalamus_import_installed SET folder=?1", [folder])
    };
    assert_eq!(chat.f.store.with_conn_fenced(write).unwrap(), 1);
}

/// The folders that the host was asked to put the chat into.
fn asked(chat: &InstalledChat) -> Vec<String> {
    let asked = chat.f.host.moved_unstarted.lock().unwrap();
    assert!(asked.iter().all(|(native, _)| native == "ses_existing"));
    asked.iter().map(|(_, folder)| folder.clone()).collect()
}

fn from(chat: &InstalledChat, folder: &str) -> Binding {
    let mut binding = chat.binding.clone();
    binding.set_folder(folder);
    binding
}

async fn begin(chat: &InstalledChat, binding: &Binding) -> Result<Value, Refusal> {
    chat.f
        .call(binding, "harness.host_start", start(MODEL, true))
        .await
}

/// The chat waits in its old folder as if nobody had tried to start it.
fn assert_waits(chat: &InstalledChat) {
    assert_eq!(installed_in(chat), OLD);
    assert!(chat.pending());
    assert!(chat.f.runner.session(&chat.reference).unwrap().is_none());
    assert!(chat.f.host.launches.lock().unwrap().is_empty());
}

#[tokio::test]
async fn an_imported_chat_starts_in_the_folder_that_the_first_start_names() {
    let chat = waiting().await;
    let binding = from(&chat, NEW);
    let started = begin(&chat, &binding).await.unwrap();
    assert_eq!(started["started"], true);
    assert_eq!(asked(&chat), [NEW]);
    assert_eq!(installed_in(&chat), NEW);
    assert!(!chat.pending());
    let record = chat.f.runner.session(&chat.reference).unwrap().unwrap();
    assert_eq!(record.project_root, NEW);
    assert_eq!(record.launch.project_root, NEW);
    let native = chat.f.host.launches.lock().unwrap()[0].native_id.clone();
    assert_eq!(native.unwrap().0, "ses_existing");

    // The same start again answers the same, and neither it nor the adoption moves the chat.
    assert_eq!(begin(&chat, &binding).await.unwrap(), started);
    let adopt = json!({"send_id": "adopt", "plan": start(MODEL, true)["plan"]});
    chat.f.call(&binding, "session.adopt", adopt).await.unwrap();
    assert_eq!(asked(&chat), [NEW]);
}

#[tokio::test]
async fn an_imported_chat_in_its_own_folder_stays_there() {
    let chat = waiting().await;
    begin(&chat, &from(&chat, OLD)).await.unwrap();
    // An earlier try can have moved the host's copy and stopped before the record said so.
    assert_eq!(asked(&chat), [OLD]);
    assert_eq!(installed_in(&chat), OLD);
}

/// Prefrontal's scope names the project's main folder for a chat that was started in one of its
/// subfolders, or in a git worktree of it.
#[tokio::test]
async fn an_imported_chat_from_a_subfolder_or_a_worktree_starts_in_the_main_folder() {
    let dir = tempfile::tempdir().unwrap();
    let main = dir.path().join("shop");
    for name in ["shop/web", "shop-feature"] {
        let folder = dir.path().join(name);
        std::fs::create_dir_all(&folder).unwrap();
        let chat = waiting().await;
        chat.f.runner.look_for_folders(send::folder::not_there);
        install_in(&chat, folder.to_str().unwrap());
        let main = main.to_str().unwrap();
        begin(&chat, &from(&chat, main)).await.unwrap();
        assert_eq!(asked(&chat), [main], "{name}");
        assert_eq!(installed_in(&chat), main);
        let record = chat.f.runner.session(&chat.reference).unwrap().unwrap();
        assert_eq!(record.launch.project_root, main);
    }
}

#[cfg(unix)]
#[tokio::test]
async fn another_name_for_the_same_folder_is_recorded() {
    let dir = tempfile::tempdir().unwrap();
    let real = dir.path().canonicalize().unwrap().join("shop");
    let link = dir.path().join("link");
    std::fs::create_dir(&real).unwrap();
    std::os::unix::fs::symlink(&real, &link).unwrap();
    let (real, link) = (real.to_str().unwrap(), link.to_str().unwrap());
    for (installed, named) in [(link, real), (real, link)] {
        let chat = waiting().await;
        install_in(&chat, installed);
        begin(&chat, &from(&chat, named)).await.unwrap();
        assert_eq!(asked(&chat), [named]);
        assert_eq!(installed_in(&chat), named);
    }
}

#[tokio::test]
async fn an_imported_chat_does_not_start_in_a_folder_that_is_not_there() {
    let chat = waiting().await;
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("file"), "").unwrap();
    chat.f.runner.look_for_folders(send::folder::not_there);
    for name in ["gone", "file"] {
        let folder = dir.path().join(name);
        let folder = folder.to_str().unwrap();
        let refused = begin(&chat, &from(&chat, folder)).await.unwrap_err();
        assert_eq!(refused.code, "invalid_params");
        assert_eq!(
            refused.message,
            format!("This chat's folder isn't on this computer: {folder}")
        );
        let detail = json!({"field": "scope", "problem": "workdir_missing", "path": folder});
        assert_eq!(refused.detail, Some(detail));
        assert!(asked(&chat).is_empty());
        assert_waits(&chat);
    }

    let there = dir.path().to_str().unwrap();
    begin(&chat, &from(&chat, there)).await.unwrap();
    assert_eq!(asked(&chat), [there]);
    assert_eq!(installed_in(&chat), there);
}

#[tokio::test]
async fn a_start_cut_off_after_the_host_moved_the_chat_goes_on() {
    let mut chat = waiting().await;
    let binding = from(&chat, NEW);
    let store = chat.f.store.clone();
    let sql = |sql: &'static str| store.with_conn_fenced(|tx| tx.execute_batch(sql)).unwrap();
    sql(
        "CREATE TRIGGER cut_off BEFORE UPDATE OF folder ON thalamus_import_installed
         BEGIN SELECT RAISE(ABORT, 'the module stopped here'); END;",
    );
    begin(&chat, &binding).await.unwrap_err();
    assert_eq!(asked(&chat), [NEW]);
    assert_waits(&chat);

    sql("DROP TRIGGER cut_off;");
    chat.f.restart();
    begin(&chat, &binding).await.unwrap();
    assert_eq!(asked(&chat), [NEW, NEW]);
    assert_eq!(installed_in(&chat), NEW);
    assert!(!chat.pending());
}

/// The chat's scope names its old folder again after such a start. The runner's record still
/// names it, too, but the host has the chat in the other one.
#[tokio::test]
async fn a_start_cut_off_after_the_host_moved_the_chat_can_go_back_to_the_old_folder() {
    let mut chat = waiting().await;
    let old = installed_in(&chat);
    let store = chat.f.store.clone();
    let sql = |sql: &'static str| store.with_conn_fenced(|tx| tx.execute_batch(sql)).unwrap();
    sql(
        "CREATE TRIGGER cut_off BEFORE UPDATE OF folder ON thalamus_import_installed
         BEGIN SELECT RAISE(ABORT, 'the module stopped here'); END;",
    );
    begin(&chat, &from(&chat, NEW)).await.unwrap_err();
    sql("DROP TRIGGER cut_off;");
    chat.f.restart();
    begin(&chat, &from(&chat, &old)).await.unwrap();
    assert_eq!(asked(&chat), [NEW, &old]);
    assert_eq!(installed_in(&chat), old);
}

#[tokio::test]
async fn a_host_that_cannot_move_an_imported_chat_refuses_its_start() {
    let chat = waiting().await;
    let binding = from(&chat, NEW);
    *chat.f.host.refuse.lock().unwrap() =
        Some(json!({"ok": false, "error": "invalid_working_directory", "folder": NEW}));
    let refused = begin(&chat, &binding).await.unwrap_err();
    assert_eq!(refused.detail.unwrap()["problem"], "workdir_missing");
    assert_eq!(asked(&chat), [NEW]);
    assert_waits(&chat);
    begin(&chat, &binding).await.unwrap();
    assert_eq!(installed_in(&chat), NEW);
}

#[tokio::test]
async fn only_prefrontal_starts_an_imported_chat_from_a_head_with_a_folder() {
    let chat = waiting().await;
    let mut other = from(&chat, NEW);
    other.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    let mut worker = from(&chat, NEW);
    worker.stamp.as_mut().unwrap().kind = subc_protocol::scope::ScopeKind::Worker;
    let mut nowhere = from(&chat, NEW);
    nowhere.stamp.as_mut().unwrap().workdir = None;
    for (binding, code) in [
        (other, "not_owner"),
        (worker, "session_moving"),
        (nowhere, "session_moving"),
    ] {
        let refused = begin(&chat, &binding).await.unwrap_err();
        assert_eq!(refused.code, code);
        assert!(asked(&chat).is_empty());
        assert_waits(&chat);
    }
}
