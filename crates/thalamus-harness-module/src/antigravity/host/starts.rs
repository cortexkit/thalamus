//! Which chats are being started: one start at a time for a chat, side by side for
//! different ones, so an agent that hangs at its start holds up no other chat.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::{
    Mutex as AsyncMutex, OwnedMutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard,
};

#[derive(Default)]
pub(super) struct Starts {
    /// Read by each start and written by the host's shutdown, which waits for them.
    running: RwLock<()>,
    /// The chats with a start under way or waiting.
    chats: Mutex<HashMap<String, Weak<AsyncMutex<()>>>>,
}

impl Starts {
    /// Wait for the chat's turn to start. It is over once the returned guards are dropped.
    pub async fn of(&self, key: &str) -> (RwLockReadGuard<'_, ()>, OwnedMutexGuard<()>) {
        let running = self.running.read().await;
        let chat = {
            let mut chats = self.chats.lock().unwrap();
            chats.retain(|_, chat| chat.strong_count() > 0);
            let held = chats.get(key).and_then(Weak::upgrade);
            held.unwrap_or_else(|| {
                let chat = Arc::default();
                chats.insert(key.to_owned(), Arc::downgrade(&chat));
                chat
            })
        };
        (running, chat.lock_owned().await)
    }

    /// Wait until no start is under way. A later one waits until the guard is dropped.
    pub async fn over(&self) -> RwLockWriteGuard<'_, ()> {
        self.running.write().await
    }
}

#[cfg(all(test, unix))]
pub(super) mod tests {
    use super::super::*;

    /// One chat's start hangs, here while it reads the program from a pipe that nothing is
    /// written to. Another chat is served meanwhile, and a shutdown waits for the start.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_hanging_start_holds_up_no_other_chat() {
        let temp = tempfile::tempdir().unwrap();
        let program = temp.path().join("program");
        let made = std::process::Command::new("mkfifo").arg(&program).status();
        assert!(made.unwrap().success());
        let (_, ledger) = crate::tests::open(&temp.path().join("store.db"));
        let config = Config {
            executable: program.clone(),
            version: crate::antigravity::PINNED_VERSION.into(),
            gateway: true,
        };
        let host = AntigravityHost::new(ledger, config, temp.path());
        let open = open_chat(temp.path());
        let launch = |chat: &str, native: Option<Uuid>| -> Launch {
            serde_json::from_value(json!({
                "session_ref": chat, "project_root": "", "open_id": Uuid::new_v4(),
                "native_id": native, "model":
                    {"id": "antigravity-gemini-4-neon", "provider": "google"},
            }))
            .unwrap()
        };
        host.sessions
            .lock()
            .unwrap()
            .insert("open".into(), open.clone());

        let hanging = {
            let (host, launch) = (host.clone(), launch("hangs", None));
            tokio::spawn(async move { host.launch("hangs", &launch, None).await.is_err() })
        };
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(!hanging.is_finished());
        let served = tokio::time::timeout(
            Duration::from_secs(5),
            host.launch("open", &launch("open", Some(open.native)), None),
        )
        .await
        .expect("a chat waited for another chat's start");
        served.unwrap();

        let stopping = {
            let host = host.clone();
            tokio::spawn(async move { host.shutdown().await })
        };
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(!stopping.is_finished(), "the stop didn't wait for a start");
        std::fs::write(&program, b"no program").unwrap();
        assert!(hanging.await.unwrap());
        stopping.await.unwrap();
    }

    /// A chat this host holds without a running agent.
    pub(in crate::antigravity::host) fn open_chat(root: &Path) -> Arc<Session> {
        let native = Uuid::new_v4();
        let folder = root.join(native.to_string());
        let decoder = Arc::new(descriptor::synthetic_decoder());
        let file = history::path(&process::home(&folder), native);
        Arc::new(Session {
            reference: "open".into(),
            journal: Arc::new(history::Journal::new(
                file.clone(),
                decoder.clone(),
                StepNames::plain(),
            )),
            content: ContentLocator::Antigravity {
                file,
                session: native.to_string(),
                executable: Default::default(),
                version: String::new(),
                sha256: String::new(),
            },
            decoder,
            folder,
            launch_id: native,
            native,
            live: Default::default(),
            indexing: Default::default(),
            turn: Default::default(),
            previous: Default::default(),
            tool_order: Default::default(),
            answers: Default::default(),
            answer_check: Default::default(),
            streaming: AtomicI64::new(-1),
            discarded: AtomicI64::new(-1),
            notes: Default::default(),
            blocks: Default::default(),
        })
    }
}
