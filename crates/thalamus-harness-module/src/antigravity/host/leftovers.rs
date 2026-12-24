//! Folders of chats whose first start came to nothing.
//!
//! A new chat's private folder is made before its agent runs, and the chat is recorded only
//! once the agent has taken the session. A start that is refused in between removes its
//! folder itself. One that a stop of the module cut off leaves it, and the next module
//! removes it: only a folder that no recorded chat and no move names, and whose agent never
//! stored a step. The second condition keeps the messages of a chat this store doesn't know,
//! as after an older copy of the store was put back.

use crate::antigravity::history;
use crate::claude_code::process as contained;
use crate::runner::Runner;
use std::collections::HashSet;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;
use thalamus_harness::process_identity;
use tokio::sync::Mutex;
use uuid::Uuid;

/// The folders an earlier module left, as this one found them at its start. One is taken
/// off before it is removed or used, with the lock held until it is gone.
#[derive(Default)]
pub(super) struct Leftovers(Mutex<HashSet<Uuid>>);

impl Leftovers {
    /// Say that folder `id` is about to be used, waiting for its removal if that has begun.
    pub async fn claim(&self, id: Uuid) {
        self.0.lock().await.remove(&id);
    }

    /// Remove the unused folders in `root`, on a thread of its own. The folders are listed
    /// before this returns, so the caller can start chats at once.
    pub fn remove_unused(
        self: &Arc<Self>,
        root: &Path,
        runner: &Arc<Runner>,
    ) -> Option<std::thread::JoinHandle<()>> {
        let found = match folders(root) {
            Ok(found) => found,
            Err(error) => {
                tracing::warn!(target: "antigravity", %error,
                    "the folders of unfinished Antigravity starts can't be listed; the next start tries again");
                return None;
            }
        };
        if found.is_empty() {
            return None;
        }
        *self
            .0
            .try_lock()
            .expect("no chat starts before the folders are listed") = found.clone();
        let (left, root) = (self.clone(), root.to_owned());
        let runner = Arc::downgrade(runner);
        Some(std::thread::spawn(move || {
            // The runner is held for the query alone, so a stop doesn't wait for the rest.
            let Some(named) = runner.upgrade().map(|runner| runner.ids_antigravity_uses()) else {
                return;
            };
            let named = match named {
                Ok(named) => named,
                Err(error) => {
                    tracing::warn!(target: "antigravity", %error,
                        "the recorded Antigravity chats can't be read, so no folder of an unfinished start is removed");
                    return;
                }
            };
            for id in found.difference(&named) {
                let folder = root.join(id.to_string());
                if !agent_gone(&folder) {
                    continue;
                }
                let mut left = left.0.blocking_lock();
                if left.remove(id) {
                    remove(&folder);
                }
            }
        }))
    }
}

/// The folders in `root` that are named like a chat's.
fn folders(root: &Path) -> io::Result<HashSet<Uuid>> {
    let entries = match std::fs::read_dir(root) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(HashSet::new()),
        entries => entries?,
    };
    let mut found = HashSet::new();
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        let id = name.to_str().and_then(|name| {
            Uuid::parse_str(name)
                .ok()
                .filter(|id| id.to_string() == name)
        });
        if let Some(id) = id.filter(|_| entry.file_type().is_ok_and(|kind| kind.is_dir())) {
            found.insert(id);
        }
    }
    Ok(found)
}

/// Whether the agent last started in `folder` is proven gone, waited for as long as a new
/// start in the same folder waits. A record that can't be read proves nothing.
fn agent_gone(folder: &Path) -> bool {
    let deadline = Instant::now() + contained::STOP_GRACE * 3;
    match contained::earlier_launch(folder) {
        Ok(None) => true,
        Ok(Some(agent)) => loop {
            if process_identity::proven_gone(&agent) {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        },
        Err(_) => false,
    }
}

/// Remove the folder of a new chat whose start was refused.
pub(super) async fn remove_refused(folder: PathBuf) {
    let removed = tokio::task::spawn_blocking(move || {
        if agent_gone(&folder) {
            remove(&folder);
        }
    });
    let _ = removed.await;
}

/// Remove `folder` unless its agent stored a step in it.
fn remove(folder: &Path) {
    match history::holds_steps(folder) {
        Ok(false) => {}
        Ok(true) => return,
        Err(error) => {
            tracing::warn!(target: "antigravity", folder = %folder.display(), %error,
                "the folder of an unfinished Antigravity start is kept, because its contents can't be read");
            return;
        }
    }
    match std::fs::remove_dir_all(folder) {
        Ok(()) => tracing::info!(target: "antigravity", folder = %folder.display(),
            "removed the folder of an Antigravity chat that never started"),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => {
            tracing::warn!(target: "antigravity", folder = %folder.display(), %error,
                "the folder of an Antigravity chat that never started could not be removed; the next start tries again");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runner::stand_in::{self, owner, Fixture};
    use serde_json::json;
    use std::fs;

    /// A chat's folder as a start makes it. With `step`, its agent stored a step.
    fn folder(root: &Path, id: Uuid, step: bool) -> PathBuf {
        let folder = root.join(id.to_string());
        let conversation = history::path(&crate::antigravity::process::home(&folder), id);
        fs::create_dir_all(conversation.parent().unwrap()).unwrap();
        let conversation = rusqlite::Connection::open(conversation).unwrap();
        conversation
            .execute_batch("CREATE TABLE steps (idx INTEGER PRIMARY KEY)")
            .unwrap();
        if step {
            conversation
                .execute("INSERT INTO steps VALUES (0)", [])
                .unwrap();
        }
        folder
    }

    fn clean(root: &Path, f: &Fixture) {
        Arc::new(Leftovers::default())
            .remove_unused(root, &f.runner)
            .unwrap()
            .join()
            .unwrap();
    }

    /// The next module removes what a stop in the middle of a first start left, and nothing
    /// else: not the folder of a recorded chat, of a chat that a move is placing, of a chat
    /// with messages that this store doesn't know, or one that is no chat's at all.
    #[tokio::test]
    async fn only_the_folder_of_an_unfinished_first_start_is_removed() {
        let f = stand_in::fixture();
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        f.call(
            &owner(),
            "session.send",
            json!({"prompt": "hello", "send_id": "first",
                "model": {"provider": "anthropic", "model": "claude-opus-5"}}),
        )
        .await
        .unwrap();
        let reference = owner().session_ref().unwrap();
        f.handover_finished(&reference).await;
        let [unused, bare, started, moved, placing, unknown] = [(); 6].map(|()| Uuid::new_v4());
        let mut chat = f.runner.session(&reference).unwrap().unwrap();
        chat.harness = crate::antigravity::HARNESS.into();
        chat.launch.open_id = started;
        chat.launch.native_id = Some(thalamus_harness::contract::NativeSessionId(
            moved.to_string(),
        ));
        let chat = json!(chat).to_string();
        f.store
            .with_conn_fenced(|tx| {
                tx.execute(
                    "UPDATE harness_runner_session SET record=?2 WHERE session_ref=?1",
                    [&reference, &chat],
                )?;
                tx.execute(
                    "INSERT INTO runner_move_cut VALUES ('a-move','[]','none')",
                    [],
                )?;
                tx.execute(
                    "INSERT INTO runner_move_reply VALUES
                     ('a-move','harness_move.translate.antigravity','{}',?1)",
                    [json!({"intent": {"id": placing}, "phase": "building"}).to_string()],
                )
                .map(drop)
            })
            .unwrap();
        for id in [unused, started, moved, placing] {
            folder(root, id, false);
        }
        fs::create_dir(root.join(bare.to_string())).unwrap();
        folder(root, unknown, true);
        fs::create_dir(root.join("step-layouts")).unwrap();

        clean(root, &f);
        let mut left: Vec<String> = fs::read_dir(root)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        left.sort();
        let mut kept = [started, moved, placing, unknown]
            .map(|id| id.to_string())
            .to_vec();
        kept.push("step-layouts".into());
        kept.sort();
        assert_eq!(left, kept);
    }

    /// A folder stays while its agent may still run, and one that a start or a move takes
    /// up again meanwhile stays for good.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_folder_in_use_again_is_not_removed() {
        let f = stand_in::fixture();
        let root = tempfile::tempdir().unwrap();
        let folder = folder(root.path(), Uuid::new_v4(), false);
        let mut agent = std::process::Command::new("sleep")
            .arg("60")
            .spawn()
            .unwrap();
        let running = process_identity::read_identity(agent.id())
            .unwrap()
            .unwrap();
        contained::record_launch(&folder, &running).unwrap();
        let leftovers = Arc::new(Leftovers::default());
        let removing = leftovers.remove_unused(root.path(), &f.runner).unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        assert!(folder.exists(), "the folder of a running agent was removed");
        let id = folder.file_name().unwrap().to_str().unwrap();
        leftovers.claim(id.parse().unwrap()).await;
        agent.kill().unwrap();
        agent.wait().unwrap();
        tokio::task::spawn_blocking(move || removing.join().unwrap())
            .await
            .unwrap();
        assert!(folder.exists(), "a folder in use again was removed");

        clean(root.path(), &f);
        assert!(!folder.exists());
    }
}
