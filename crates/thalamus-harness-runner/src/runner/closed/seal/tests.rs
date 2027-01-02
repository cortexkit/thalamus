use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use cortexkit_role_llm_runner::sealed::unavailable_reasons;
use serde_json::json;
use thalamus_harness_archive::{
    add_key, no_keys, part_folders, DeploymentKey, PartName, Store, HARNESSES, REPLACED_KEPT_MS,
};

use super::super::files::{ClosedFiles, ClosedKeys};
use super::*;
use crate::runner::compaction::rig::{Rig, Shape};

const KEY: [u8; 32] = [7; 32];

/// A vault that holds one key and can be locked.
#[derive(Default)]
pub(in crate::runner) struct Vault(pub AtomicBool);

#[async_trait::async_trait]
impl ClosedKeys for Arc<Vault> {
    async fn load(&self, ring: &DeploymentKey, _every: bool) -> Result<(), String> {
        if self.0.load(Ordering::SeqCst) {
            return Err("locked".into());
        }
        add_key(ring, 1, &KEY, true);
        Ok(())
    }
}

pub(in crate::runner) struct Sealed {
    pub rig: Rig,
    pub folder: tempfile::TempDir,
    pub vault: Arc<Vault>,
}

impl Sealed {
    /// An agent's own chat of `turns` turns with tool calls, whose files go to a temporary
    /// folder.
    pub async fn new(turns: usize) -> Self {
        Self::of(Shape::Pi.turns(0, turns, 2, 1_000)).await
    }

    /// A chat of Pi with these `messages`.
    pub async fn of(messages: Vec<serde_json::Value>) -> Self {
        Self::on(Shape::Pi, messages).await
    }

    /// A chat of the program that `shape` plays with these `messages`.
    pub async fn on(shape: Shape, messages: Vec<serde_json::Value>) -> Self {
        let mut rig = Rig::new(shape, messages).await;
        rig.index();
        rig.rewrite(|session| {
            session.owner.principal = subc_protocol::Principal::Reserved {
                module_id: "prefrontal".into(),
            };
            session.launch.agent = Some("agent-fixture".into());
        });
        let (system, tools) = crate::runner::compaction::rig::surface();
        rig.set_up(&system, &tools).await;
        let folder = tempfile::tempdir().unwrap();
        let vault = Arc::<Vault>::default();
        rig.runner
            .set_closed_files(ClosedFiles::new(folder.path(), Arc::new(vault.clone())));
        Self { rig, folder, vault }
    }

    /// Start with the same store and vault, but no cached keys or readers.
    pub(super) fn restart(&mut self) {
        self.rig.restart();
        self.rig.runner.set_closed_files(ClosedFiles::new(
            self.folder.path(),
            Arc::new(self.vault.clone()),
        ));
        self.rig.index();
    }

    /// Apply a view that keeps the newest `kept` messages, five to a turn, and answer the
    /// border that it gives the chat.
    pub async fn cut(&mut self, kept: usize) -> u64 {
        self.rig.hand_over(kept).await;
        let (system, tools) = crate::runner::compaction::rig::surface();
        self.rig.step(&system, &tools).await;
        let runner = &self.rig.runner;
        let border = runner.closed_border(&self.rig.key).await.unwrap().unwrap();
        assert!(border < runner.closed_cut(&self.rig.key).unwrap().unwrap());
        border
    }

    /// The route of the coordinator that owns the chat.
    pub fn owner(&self) -> crate::runner::Binding {
        let mut owner = self.rig.provider.clone();
        owner.role_versions = None;
        owner.principal = Some(subc_protocol::Principal::Reserved {
            module_id: "prefrontal".into(),
        });
        owner
    }

    pub async fn seal(&self) {
        self.rig.runner.queue_sealing(&self.rig.key, true);
        self.wait_for_sealing().await;
    }

    async fn wait_for_sealing(&self) {
        tokio::time::timeout(Duration::from_secs(60), async {
            while !self.rig.runner.seals.idle() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the job ends");
    }

    pub fn part(&self) -> ClosedPart {
        let closed = self
            .rig
            .runner
            .store
            .read(&self.rig.key, |tx| tx.closed_session())
            .unwrap();
        closed.expect("the chat has a part").part
    }

    /// The files hold what the harness holds, from message 1 to `border`.
    async fn holds(&self, border: u64) {
        assert_eq!(self.rig.runner.seals.refused(&self.rig.key), None);
        let part = self.part();
        assert_eq!(part.damaged, None);
        assert_eq!(part.through().unwrap().ordinal, border);
        let named = part.reference.unwrap();
        assert_eq!(named.store, HARNESSES);
        cortexkit_role_llm_runner::sealed::check_parts(std::slice::from_ref(&named)).unwrap();
        let files = self.rig.runner.closed_files.get().unwrap();
        let stored = files
            .reader(&named)
            .await
            .unwrap()
            .page(1, usize::MAX >> 1)
            .await
            .unwrap();
        let history = self.rig.runner.closed_history(&self.rig.key).await.unwrap();
        let native = self
            .rig
            .runner
            .closed_page(&history, 1, border as usize, usize::MAX, None)
            .await
            .unwrap()
            .messages;
        assert_eq!(stored.len() as u64, border);
        for (stored, native) in stored.into_iter().zip(native) {
            assert_eq!(stored, normalize(native).unwrap());
        }
    }

    fn store(&self) -> Store {
        let keys = no_keys();
        add_key(&keys, 1, &KEY, true);
        Store::open(&part_folders(self.folder.path(), HARNESSES)[0], keys)
    }

    fn name(&self) -> PartName {
        PartName {
            project_root: "closed-history".into(),
            harness: "thalamus-harness".into(),
            session: self.part().part,
        }
    }

    async fn native(&self, last: usize) -> Vec<ClosedMessage> {
        let runner = &self.rig.runner;
        let history = runner.closed_history(&self.rig.key).await.unwrap();
        runner
            .closed_page(&history, 1, last, usize::MAX, None)
            .await
            .unwrap()
            .messages
    }
}

#[tokio::test]
async fn closed_messages_are_sealed_up_to_each_new_cut() {
    let mut chat = Sealed::new(12).await;
    let first = chat.cut(20).await;
    chat.seal().await;
    chat.holds(first).await;
    let part = chat.part().part;

    let second = chat.cut(10).await;
    assert!(second > first);
    chat.seal().await;
    chat.holds(second).await;
    assert_eq!(chat.part().part, part, "the same part grows");
}

/// The files as a backup brings them back: without the lease files of the computer that
/// wrote them. The part is read and grows; a new lease file is made. `logs` can't be left
/// out the same way: a reader doesn't need them, a writer does.
#[tokio::test]
async fn a_part_without_its_lease_files_is_read_and_grows() {
    let mut chat = Sealed::new(12).await;
    let first = chat.cut(20).await;
    chat.seal().await;
    chat.holds(first).await;
    let root = part_folders(chat.folder.path(), HARNESSES)[0].clone();
    std::fs::remove_dir_all(root.join("leases")).unwrap();
    let named = chat.part().reference.unwrap();
    let reader = chat.store().open_reader(&named).await.unwrap();
    assert_eq!(reader.page(1, 100).await.unwrap().len() as u64, first);
    let second = chat.cut(10).await;
    assert!(second > first);
    chat.seal().await;
    chat.holds(second).await;

    std::fs::remove_dir_all(root.join("logs")).unwrap();
    let named = chat.part().reference.unwrap();
    let reader = chat.store().open_reader(&named).await.unwrap();
    assert_eq!(reader.page(1, 100).await.unwrap().len() as u64, second);
    assert!(chat.store().reopen_writer(chat.name()).await.is_err());
}

fn files_under(folder: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(folder).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(files_under(&path));
        } else {
            found.push(path);
        }
    }
    found
}

#[cfg(windows)]
fn folders_under(folder: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut found = vec![folder.to_path_buf()];
    for entry in std::fs::read_dir(folder).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(folders_under(&path));
        }
    }
    found
}

/// A log grows in place, so a backup can copy half of its last record.
#[tokio::test]
async fn half_a_record_at_the_end_of_a_copied_log_harms_no_part() {
    let mut chat = Sealed::new(12).await;
    let first = chat.cut(20).await;
    chat.seal().await;
    let logs = files_under(&part_folders(chat.folder.path(), HARNESSES)[0].join("logs"));
    assert!(!logs.is_empty());
    for log in logs {
        let mut bytes = std::fs::read(&log).unwrap();
        bytes.extend_from_within(..12);
        std::fs::write(&log, bytes).unwrap();
    }
    chat.holds(first).await;
    let second = chat.cut(10).await;
    assert!(second > first);
    chat.seal().await;
    chat.holds(second).await;
}

/// A backup lists the files, a seal step ends, and only then are the files read. The copied
/// head names files that aren't in the copy; the head before it leads to all that the copied
/// row of the store names.
#[tokio::test]
async fn a_copied_head_newer_than_the_copied_files_gives_way_to_the_one_before() {
    let mut chat = Sealed::new(12).await;
    let first = chat.cut(20).await;
    chat.seal().await;
    let named = chat.part().reference.unwrap();
    let root = part_folders(chat.folder.path(), HARNESSES)[0].clone();
    let listed = files_under(&root);
    assert!(chat.cut(10).await > first);
    chat.seal().await;

    let copy = tempfile::tempdir().unwrap();
    let copied = part_folders(copy.path(), HARNESSES)[0].clone();
    for file in listed {
        let to = copied.join(file.strip_prefix(&root).unwrap());
        std::fs::create_dir_all(to.parent().unwrap()).unwrap();
        std::fs::copy(&file, &to).unwrap();
        // As the restore command does it: on Windows a copy is readable by administrators.
        #[cfg(windows)]
        broca_owner_only::repair(&to).unwrap();
    }
    #[cfg(windows)]
    for folder in folders_under(copy.path()) {
        broca_owner_only::repair(folder).unwrap();
    }
    let keys = no_keys();
    add_key(&keys, 1, &KEY, true);
    let store = Store::open(&copied, keys);
    assert!(store.open_reader(&named).await.is_err());

    let files = ClosedFiles::new(copy.path(), Arc::new(chat.vault.clone()));
    let read = files.reader(&named).await.unwrap().page(1, 100).await;
    let native = chat.native(first as usize).await.into_iter();
    let native: Vec<_> = native.map(|message| normalize(message).unwrap()).collect();
    assert_eq!(read.unwrap(), native);
    drop(store.reopen_writer(chat.name()).await.unwrap());
}

/// A change of harness gives a chat another name, and it still has to be able to go back.
#[tokio::test]
async fn files_that_a_later_step_replaced_go_after_a_day_also_when_the_chat_rests() {
    let mut chat = Sealed::new(12).await;
    let border = chat.cut(20).await;
    chat.seal().await;
    let sealed = crate::now().0;
    let logs = |chat: &Sealed| {
        let logs = part_folders(chat.folder.path(), HARNESSES)[0].join("logs");
        std::fs::read_dir(logs)
            .unwrap()
            .flat_map(|part| std::fs::read_dir(part.unwrap().path()).unwrap())
            .count()
    };
    let written = logs(&chat);
    assert!(
        written > 1,
        "the sealed messages' log stays beside the open one"
    );

    // A read that began before the seal can still need them.
    chat.rig
        .runner
        .collect_replaced(sealed + REPLACED_KEPT_MS / 2)
        .await;
    assert_eq!(logs(&chat), written);

    // The chat did nothing since, and its files still get smaller. The messages stay readable.
    let later = sealed + REPLACED_KEPT_MS;
    chat.rig.runner.collect_replaced(later).await;
    assert_eq!(logs(&chat), 1);
    chat.holds(border).await;
    let left = chat
        .rig
        .runner
        .store
        .collectable_parts(u64::MAX >> 1)
        .unwrap();
    assert!(left.is_empty(), "{left:?}");

    // The next step replaces files again.
    let border = chat.cut(5).await;
    chat.seal().await;
    chat.holds(border).await;
    assert!(logs(&chat) > 1);
    let left = chat
        .rig
        .runner
        .store
        .collectable_parts(u64::MAX >> 1)
        .unwrap();
    assert_eq!(left, [chat.part().part]);
}

/// The names are said for a chat that can be sealed, whether or not it has a part yet. While they
/// can't be read, nothing is said: a list that lacks one would let a move start that can't end.
#[tokio::test]
async fn a_chat_says_which_formats_it_needs_only_when_it_can_tell() {
    let written = thalamus_harness_archive::written_formats();
    let expected = Some([(HARNESSES.to_owned(), written)].into());
    let mut chat = Sealed::new(6).await;
    let key = chat.rig.key.clone();
    assert_eq!(chat.rig.runner.sealed_formats(&key).await, expected);
    chat.cut(10).await;
    chat.seal().await;
    assert_eq!(chat.rig.runner.sealed_formats(&key).await, expected);

    chat.restart();
    chat.vault.0.store(true, Ordering::SeqCst);
    assert_eq!(chat.rig.runner.sealed_formats(&key).await, None);
    chat.vault.0.store(false, Ordering::SeqCst);
    assert_eq!(chat.rig.runner.sealed_formats(&key).await, expected);

    let files = part_folders(chat.folder.path(), HARNESSES).remove(0);
    std::fs::remove_dir_all(files).unwrap();
    // The names of a part are read once.
    assert_eq!(chat.rig.runner.sealed_formats(&key).await, expected);
    chat.restart();
    assert_eq!(chat.rig.runner.sealed_formats(&key).await, None);
}

#[tokio::test]
async fn a_new_view_starts_the_job_and_a_locked_vault_stops_no_chat() {
    let mut chat = Sealed::new(6).await;
    chat.vault.0.store(true, Ordering::SeqCst);
    let cut = chat.cut(10).await;
    tokio::time::timeout(Duration::from_secs(30), async {
        while !chat.rig.runner.seals.is_locked() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the job asks for the key");
    assert_eq!(chat.part().through(), None);
    assert_eq!(chat.rig.runner.seals.refused(&chat.rig.key), None);

    chat.vault.0.store(false, Ordering::SeqCst);
    chat.seal().await;
    chat.holds(cut).await;
}

#[tokio::test(start_paused = true)]
async fn low_space_stops_new_parts_and_pages_until_the_worker_retries() {
    const FLOOR: u64 = 5 * 1024 * 1024 * 1024;
    let mut chat = Sealed::new(12).await;
    let runner = chat.rig.runner.clone();
    let files = runner.closed_files().unwrap();
    let key = chat.rig.key.clone();
    files.set_available_space_for_test(FLOOR - 1);
    let paused = runner.seals.progress.notified();
    tokio::pin!(paused);
    paused.as_mut().enable();
    let first = chat.cut(20).await;
    paused.await;
    assert_eq!(
        runner.store.read(&key, |tx| tx.closed_session()).unwrap(),
        None
    );
    assert_eq!(files_below(chat.folder.path()), 0);

    files.set_available_space_for_test(FLOOR);
    tokio::time::advance(RETRY + TURN).await;
    chat.wait_for_sealing().await;
    chat.holds(first).await;
    assert_eq!(runner.sealed_history_space_warning(), None);

    files.set_available_space_for_test(FLOOR - 1);
    let paused = runner.seals.progress.notified();
    tokio::pin!(paused);
    paused.as_mut().enable();
    let second = chat.cut(10).await;
    paused.await;
    assert!(second > first);
    assert_eq!(chat.part().through().unwrap().ordinal, first);
    assert_eq!(
        runner.sealed_history_space_warning(),
        Some(super::super::files::LOW_SPACE)
    );

    files.set_available_space_for_test(FLOOR);
    tokio::time::advance(RETRY + TURN).await;
    chat.wait_for_sealing().await;
    chat.holds(second).await;
}

#[tokio::test(start_paused = true)]
async fn a_waiting_change_of_harness_seals_on_a_disk_too_full_for_the_background() {
    use super::super::files::MOVE_SPACE_FLOOR;
    let mut chat = Sealed::new(12).await;
    let runner = chat.rig.runner.clone();
    let files = runner.closed_files().unwrap();
    let key = chat.rig.key.clone();
    let too_few = MOVE_SPACE_FLOOR - 1;
    files.set_available_space_for_test(too_few);
    let paused = runner.seals.progress.notified();
    tokio::pin!(paused);
    paused.as_mut().enable();
    let border = chat.cut(20).await;
    paused.await;
    assert_eq!(
        runner.sealed_for_move(&key).await.unwrap(),
        ForMove::LowSpace { free: too_few }
    );
    assert_eq!(files_below(chat.folder.path()), 0);

    // The background is still stopped here, and the health message says so.
    files.set_available_space_for_test(MOVE_SPACE_FLOOR);
    let sealed = loop {
        match runner.sealed_for_move(&key).await.unwrap() {
            ForMove::Behind { .. } => tokio::time::advance(TURN).await,
            answer => break answer,
        }
    };
    let ForMove::Sealed(through) = sealed else {
        panic!("{sealed:?}");
    };
    assert_eq!(through.ordinal, border);
    chat.holds(border).await;
    assert_eq!(
        runner.sealed_history_space_warning(),
        Some(super::super::files::LOW_SPACE)
    );
}

#[test]
fn forty_chats_share_one_sealing_worker() {
    let seals = Seals::default();
    let chats: Vec<_> = (0..40).map(|i| format!("agent-chat-{i}")).collect();
    for (i, chat) in chats.iter().enumerate() {
        assert_eq!(seals.ask(chat, false), i == 0);
    }
    for chat in &chats {
        assert_eq!(seals.take(None).as_ref(), Some(chat));
        assert!(!seals.hurried(chat), "initial backfill uses the paced path");
        seals.ended(chat, false);
    }
    assert_eq!(seals.take(None), None);
}

#[test]
fn a_resting_chat_goes_first_but_not_before_a_waiting_change_of_harness() {
    let seals = Seals::default();
    for chat in ["busy", "resting", "last"] {
        seals.ask(chat, false);
    }
    assert_eq!(seals.unhurried(), ["busy", "resting", "last"]);
    assert_eq!(seals.take(Some("resting")).as_deref(), Some("resting"));
    seals.ended("resting", false);
    seals.ask("moving", true);
    assert!(seals.unhurried().is_empty());
    assert_eq!(seals.take(Some("last")).as_deref(), Some("moving"));
    seals.ended("moving", false);
    assert_eq!(seals.take(Some("gone")).as_deref(), Some("busy"));
}

/// A turn can take hours, or stand for days at a used-up limit. The other chats don't wait for
/// its end.
#[tokio::test(start_paused = true)]
async fn a_chat_in_a_long_turn_lets_the_resting_ones_go_first() {
    let (chat, cut) = unsealed().await;
    let runner = chat.rig.runner.clone();
    let (key, other) = (chat.rig.key.clone(), "a-resting-chat");
    let session = runner.session(&key).unwrap().unwrap();
    let written = runner.store.write(other, |tx| tx.put_session(&session, 0));
    written.unwrap();
    long_turn(&chat, "active");
    // The job tries again once its pause for the key is over.
    tokio::time::sleep(RETRY + PATIENCE * 3).await;
    assert_eq!(runner.seals.queue().active.as_deref(), Some(key.as_str()));

    runner.queue_sealing(other, false);
    tokio::time::timeout(PATIENCE * 2, async {
        while runner
            .seals
            .queue()
            .waiting
            .iter()
            .any(|waiting| waiting == other)
            || runner.seals.queue().active.as_deref() == Some(other)
        {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the resting chat had its turn");
    assert_eq!(chat.part().through(), None, "the busy chat still waits");

    long_turn(&chat, "completed");
    chat.wait_for_sealing().await;
    chat.holds(cut).await;
}

/// The job has the lock that the clean-up needs while it waits for a turn. A turn that stands for
/// days at a used-up limit must not keep the replaced files of every chat for as long.
#[tokio::test(start_paused = true)]
async fn replaced_files_go_also_while_the_job_waits_for_a_long_turn() {
    let mut chat = Sealed::new(12).await;
    chat.cut(20).await;
    chat.seal().await;
    let later = crate::now().0 + REPLACED_KEPT_MS;
    let runner = chat.rig.runner.clone();
    let key = chat.rig.key.clone();
    let border = chat.cut(5).await;
    long_turn(&chat, "active");
    runner.queue_sealing(&key, false);
    tokio::time::sleep(PATIENCE * 3).await;
    assert_eq!(runner.seals.queue().active.as_deref(), Some(key.as_str()));
    assert!(!runner.store.collectable_parts(later).unwrap().is_empty());

    tokio::time::timeout(PATIENCE * 3, runner.collect_replaced(later))
        .await
        .expect("the clean-up had its turn");
    assert!(runner.store.collectable_parts(later).unwrap().is_empty());

    long_turn(&chat, "completed");
    chat.wait_for_sealing().await;
    chat.holds(border).await;
}

/// Save a run of `chat` in `state`.
fn long_turn(chat: &Sealed, state: &str) {
    let (runner, key) = (&chat.rig.runner, &chat.rig.key);
    let session = runner.session(key).unwrap().unwrap();
    let run: crate::runner::RunRecord = serde_json::from_value(serde_json::json!({
        "run_id": "long-turn", "lineage": session.lineage, "send_id": "long-turn-send",
        "state": state, "started_at": 1000,
    }))
    .unwrap();
    let saved = runner.store.write(key, |tx| tx.put_run(&run.run_id, &run));
    saved.unwrap();
}

/// A chat with closed messages that aren't sealed yet, and the border that they end at.
async fn unsealed() -> (Sealed, u64) {
    let mut chat = Sealed::new(6).await;
    chat.vault.0.store(true, Ordering::SeqCst);
    let cut = chat.cut(10).await;
    tokio::time::timeout(Duration::from_secs(30), async {
        while !chat.rig.runner.seals.is_locked() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the job asks for the key");
    chat.vault.0.store(false, Ordering::SeqCst);
    (chat, cut)
}

/// The store refuses every write of a chat that is held for a move. Files sealed then would run
/// ahead of the record, and the chat's next session writes the same files on from the record.
#[tokio::test]
async fn a_chat_held_for_a_move_is_sealed_once_it_is_free_again() {
    let (chat, cut) = unsealed().await;
    let gate = chat.rig.runner.store.cuts.gate.clone();
    let key = chat.rig.key.clone();
    let held = gate.reserve("the-move", &[key.as_str()]).ok().unwrap();
    chat.seal().await;
    assert_eq!(files_below(chat.folder.path()), 0, "nothing is written");
    assert_eq!(chat.part().through(), None);
    assert_eq!(chat.rig.runner.seals.refused(&key), None);

    drop(held);
    chat.seal().await;
    chat.holds(cut).await;
    assert_ne!(files_below(chat.folder.path()), 0);
}

/// Just after the module's start a harness can't be asked yet. That says nothing about its
/// messages, so the chat isn't given up.
#[tokio::test]
async fn a_harness_that_cannot_be_read_now_is_asked_again() {
    let (chat, cut) = unsealed().await;
    let unreadable = &chat.rig.host.messages_fail;
    unreadable.store(true, Ordering::SeqCst);
    chat.seal().await;
    assert_eq!(chat.part().through(), None);
    assert_eq!(chat.rig.runner.seals.refused(&chat.rig.key), None);

    unreadable.store(false, Ordering::SeqCst);
    chat.seal().await;
    chat.holds(cut).await;
}

/// Whoever offers a change of harness can say beforehand that this chat can't make one. Only
/// what time alone doesn't change is said, and then the change is refused for the same reason.
#[tokio::test]
async fn the_chats_head_says_that_it_cannot_be_sealed() {
    let (mut chat, _) = unsealed().await;
    let key = chat.rig.key.clone();
    let blocked = async |chat: &Sealed| {
        let head = chat.rig.runner.head(&chat.owner(), &json!({})).await;
        let head = head.unwrap();
        let blocked = head.get("seal_blocked").cloned();
        if let Some(blocked) = &blocked {
            let name = format!(
                "head-seal-blocked-{}.json",
                blocked["reason"].as_str().unwrap()
            );
            crate::runner::tests::record_host_parity_sample(&name, &head);
        }
        let refused = match chat.rig.runner.sealed_for_move(&key).await.unwrap() {
            ForMove::Unable(reason) if reason != reasons::KEY_UNAVAILABLE => json!(reason),
            _ => json!(null),
        };
        let said = blocked
            .as_ref()
            .map_or(json!(null), |it| it["reason"].clone());
        assert_eq!(said, refused);
        if let Some(reason) = said.as_str() {
            assert!(unavailable_reasons::LASTING.contains(&reason), "{reason}");
        }
        blocked
    };
    // The vault gives no key now, but may in a minute.
    chat.vault.0.store(true, Ordering::SeqCst);
    assert_eq!(blocked(&chat).await, None);

    let why = "a call's result is \"words of the chat\"".to_owned();
    let runner = &chat.rig.runner;
    runner.stop_sealing(&key, reasons::UNSUPPORTED, Some(7), why);
    let said = json!({"reason": "unsupported",
        "message": "message 7 can't be sealed; the log of Third-Party Harnesses says why"});
    assert_eq!(blocked(&chat).await, Some(said));

    // The next version may be able to, so each start looks again.
    chat.vault.0.store(false, Ordering::SeqCst);
    chat.restart();
    chat.seal().await;
    assert_eq!(blocked(&chat).await, None);

    let part = chat.part().part;
    let marked = (chat.rig.runner.store).write(&key, |tx| {
        tx.damage_closed_part(&part, "a file is cut short", 1)
    });
    marked.unwrap();
    let said = blocked(&chat).await.unwrap();
    assert_eq!(said["reason"], "damaged");
}

fn files_below(folder: &std::path::Path) -> usize {
    let entries = std::fs::read_dir(folder).unwrap();
    entries
        .map(|entry| entry.unwrap().path())
        .map(|path| match path.is_dir() {
            true => files_below(&path),
            false => 1,
        })
        .sum()
}

/// A stop can come after a page, or after the seal and before the record of it.
#[tokio::test]
async fn what_a_stop_left_in_the_files_is_finished_and_compared() {
    for sealed in [false, true] {
        let mut chat = Sealed::new(8).await;
        let cut = chat.cut(10).await;
        // The part's row is written, its files aren't.
        chat.rig.runner.closed_part(&chat.rig.key).unwrap().unwrap();
        let native = chat.native(cut as usize).await;
        let turn = native
            .iter()
            .skip(1)
            .position(|message| message.results.is_empty())
            .unwrap()
            + 1;
        let mut writer = chat.store().open_writer(chat.name(), 1, 0).await.unwrap();
        let ids =
            |messages: &[ClosedMessage]| messages.iter().map(|m| m.entry.mid.clone()).collect();
        if sealed {
            writer.begin_step(ids(&native[..turn])).unwrap();
        } else {
            writer.begin_step(ids(&native)).unwrap();
        }
        writer.append_page(native[..turn].to_vec()).await.unwrap();
        if sealed {
            writer.seal(1).await.unwrap();
        }
        drop(writer);
        chat.seal().await;
        chat.holds(cut).await;
    }
}

#[tokio::test]
async fn files_that_differ_from_the_harness_are_written_again_once() {
    let mut chat = Sealed::new(8).await;
    let cut = chat.cut(10).await;
    chat.rig.runner.closed_part(&chat.rig.key).unwrap().unwrap();
    let mut wrong = chat.native(1).await;
    let cortexkit_role_compaction::part::PartBody::Text { text, .. } =
        &mut wrong[0].entry.parts[0].body
    else {
        panic!("a prompt starts the chat");
    };
    *text = format!("{} changed", text.as_str()).into();
    let old = chat.name();
    let mut writer = chat.store().open_writer(old.clone(), 1, 0).await.unwrap();
    writer.begin_step(vec![wrong[0].entry.mid.clone()]).unwrap();
    writer.append_page(wrong).await.unwrap();
    writer.seal(1).await.unwrap();
    drop(writer);

    chat.seal().await;
    chat.holds(cut).await;
    assert_ne!(chat.name().session, old.session);
    assert!(
        chat.store().reopen_writer(old).await.is_err(),
        "the wrong files are deleted"
    );
}

impl Sealed {
    /// Undo the last sealed message. The record then names a message the chat no longer has.
    fn undo_sealed(&self) -> ClosedPart {
        let part = self.part();
        let mut undone = part.reference.clone().unwrap();
        undone.through.mid = "undone".into();
        self.rig
            .runner
            .store
            .write(&self.rig.key, |tx| {
                tx.move_closed_through(&part.part, part.reference.as_ref(), &undone, 1)
            })
            .unwrap()
            .unwrap();
        part
    }
}

/// However often a chat is undone: its files are sound each time.
#[tokio::test]
async fn an_undo_behind_the_seal_writes_the_part_again() {
    let mut chat = Sealed::new(8).await;
    let cut = chat.cut(10).await;
    chat.seal().await;
    for _ in 0..3 {
        let part = chat.undo_sealed();
        chat.seal().await;
        chat.holds(cut).await;
        assert_ne!(chat.part().part, part.part);
    }
}

#[tokio::test]
async fn a_part_held_for_a_move_is_written_again_once_it_is_free() {
    let mut chat = Sealed::new(8).await;
    let cut = chat.cut(10).await;
    chat.seal().await;
    let part = chat.undo_sealed();
    let locator = part.reference.as_ref().unwrap().locator.clone();
    let parts = &chat.rig.runner.store.cuts.parts;
    let held = parts.hold("the-move", [locator.as_str()]);
    chat.seal().await;
    assert_eq!(chat.part().part, part.part, "a move needs the files");
    assert_eq!(chat.part().damaged, None);
    assert_eq!(chat.rig.runner.seals.refused(&chat.rig.key), None);

    drop(held);
    chat.seal().await;
    chat.holds(cut).await;
    assert_ne!(chat.part().part, part.part);
}

#[tokio::test]
async fn only_an_agents_own_chat_is_sealed() {
    let mut chat = Sealed::new(6).await;
    chat.cut(10).await;
    chat.rig.rewrite(|session| session.launch.agent = None);
    chat.seal().await;
    let closed = chat
        .rig
        .runner
        .store
        .read(&chat.rig.key, |tx| tx.closed_session())
        .unwrap();
    assert!(closed.is_none_or(|closed| closed.part.through().is_none()));
    assert!(chat.rig.runner.store.sealing_sessions().unwrap().is_empty());
}

/// The chat used last is the one whose person may want to change its harness now.
#[tokio::test]
async fn the_chat_used_last_is_sealed_first() {
    let chat = Sealed::new(6).await;
    chat.rig.rewrite(|session| session.last_activity = 10);
    let runner = &chat.rig.runner;
    let own = runner.session(&chat.rig.key).unwrap().unwrap();
    for (key, last_activity) in [("a-before", 5), ("b-after", 20)] {
        let mut other = own.clone();
        other.last_activity = last_activity;
        let written = runner.store.write(key, |tx| tx.put_session(&other, 0));
        written.unwrap();
    }
    let sessions = runner.store.sealing_sessions().unwrap();
    assert_eq!(sessions, ["b-after", &chat.rig.key, "a-before"]);
}

/// What doesn't fit into one write ends before a turn, and the next write goes on from there.
#[tokio::test]
async fn a_write_that_is_full_ends_at_a_whole_turn() {
    let mut chat = Sealed::new(8).await;
    let border = chat.cut(10).await;
    let native = chat.native(border as usize).await;
    let runner = chat.rig.runner.clone();
    runner.seals.queue().hurried.insert(chat.rig.key.clone());
    let history = runner.closed_history(&chat.rig.key).await.unwrap();
    let size = |messages: &[ClosedMessage]| -> usize {
        messages.iter().map(|m| message_size(m).unwrap()).sum()
    };
    // From room for a whole turn on, a write may end behind any message of the next one: also
    // behind a call, and behind a call's result.
    let hold = runner.store.cuts.parts.enter("files").unwrap();
    let turn = 5;
    for more in 0..=turn {
        let limit = size(&native[..turn + more + 1]) - 1;
        let (mut read, mut base, mut writes) = (Vec::new(), None, 0);
        while (read.len() as u64) < border {
            let at = read.len() as u64 + 1;
            let (messages, next) = runner
                .read_to(&hold, &history, (at, border), limit, base)
                .await
                .unwrap();
            assert!(size(&messages) <= limit && !messages.is_empty());
            assert!(messages[0].results.is_empty(), "a write starts a turn");
            read.extend(messages);
            base = next;
            writes += 1;
        }
        assert_eq!(read, native);
        assert!(writes > 1);
    }

    // A turn that is larger than a write is refused by name.
    let first = size(&native[..1]);
    let calls = native.iter().position(|m| !m.results.is_empty()).unwrap();
    let limit = size(&native[calls - 1..=calls]) - 1;
    assert!(limit > first);
    let at = calls as u64;
    let refused = runner
        .read_to(&hold, &history, (at, border), limit, None)
        .await;
    assert!(
        matches!(&refused, Err(Stop::Never(_, why)) if why.contains("byte limit")),
        "{:?}",
        refused.map(|(messages, _)| messages.len())
    );
}

/// The numbers of the parts of each of the chat's own messages, by the message's number.
async fn numbers(chat: &Sealed) -> Vec<(u64, Vec<u64>)> {
    let runner = &chat.rig.runner;
    let session = runner.session(&chat.rig.key).unwrap().unwrap();
    let (_, whole, _) = runner
        .whole_transcript(&chat.rig.key, &session)
        .await
        .unwrap();
    whole
        .iter()
        .map(|entry| {
            let tags = entry.parts.iter().filter_map(|part| part.tag).collect();
            (entry.ordinal, tags)
        })
        .collect()
}

const BORDER: u64 = 900;
const BORDER_TAG: u64 = 1_200;

/// An agent's chat that came from another harness with its messages up to [`BORDER`] in
/// sealed files, whose own `turns` turns follow.
async fn after_a_border(turns: usize) -> Sealed {
    let mut chat = Sealed::new(turns).await;
    let mut stored = chat.rig.stored();
    let views = Arc::make_mut(&mut stored.views);
    views.import_tag_floor = Some(BORDER_TAG);
    views.border = Some(SealedThrough::new(BORDER, "closed_900", BORDER_TAG));
    chat.rig
        .compaction()
        .sessions
        .store_for_test()
        .put(&chat.rig.key, &stored)
        .unwrap();
    let lineage = "lin_move_sealed";
    chat.rig
        .runner
        .store
        .write(&chat.rig.key, |tx| tx.create_lineage(lineage))
        .unwrap();
    chat.rig.rewrite(|session| {
        session.lineage = lineage.into();
        session.lineage_generation = 100;
    });
    chat.restart();
    assert_eq!(numbers(&chat).await[0].0, BORDER + 1);
    chat
}

/// The files hold the chat's own messages up to `border`, each with the number its parts
/// start above as the chat gives it.
async fn holds_from_the_border(chat: &Sealed, border: u64) {
    let runner = &chat.rig.runner;
    assert_eq!(runner.seals.refused(&chat.rig.key), None);
    let part = chat.part();
    assert_eq!((part.first, part.tag_before), (BORDER + 1, BORDER_TAG));
    assert_eq!(part.through().unwrap().ordinal, border);
    let named = part.reference.unwrap();
    let stored = runner
        .closed_files
        .get()
        .unwrap()
        .reader(&named)
        .await
        .unwrap()
        .page(BORDER + 1, usize::MAX >> 1)
        .await
        .unwrap();
    assert_eq!(stored.len() as u64, border - BORDER);
    let mut above = BORDER_TAG;
    for (stored, (ordinal, tags)) in stored.iter().zip(numbers(chat).await) {
        assert_eq!(stored.entry.ordinal, ordinal);
        if let Some(first) = tags.first() {
            above = first - 1;
        }
        assert_eq!(stored.tag_base, Some(above), "message {ordinal}");
        above = tags.last().copied().unwrap_or(above);
    }
}

#[tokio::test]
async fn a_chat_whose_view_cuts_at_its_border_seals_what_follows_it() {
    let mut chat = after_a_border(4).await;
    let view = cortexkit_role_compaction::view::View::seal(
        chat.rig.version + 1,
        vec![cortexkit_role_compaction::view::Edit::new(
            chat.rig.version + 1,
            cortexkit_role_compaction::view::EditOp::Cut {
                through: "closed_900".into(),
            },
        )],
    );
    chat.rig.version += 1;
    let answer = chat
        .rig
        .runner
        .compaction_serve(
            &chat.rig.provider,
            cortexkit_role_compaction::ops::SESSION_APPLY_VIEW,
            serde_json::json!({"view": view}),
        )
        .await
        .unwrap();
    assert_eq!(answer["answer"], "accepted", "{answer}");
    let (system, tools) = crate::runner::compaction::rig::surface();
    chat.rig.step(&system, &tools).await;

    // Nothing of the chat's own is behind the cut: it could move again after the border it
    // has, and there is no part, no refusal and nothing queued.
    let (runner, key) = (chat.rig.runner.clone(), chat.rig.key.clone());
    assert_eq!(runner.closed_cut(&key).unwrap(), Some(BORDER));
    assert_eq!(runner.closed_border(&key).await.unwrap(), Some(BORDER));
    chat.seal().await;
    assert_eq!(runner.seals.refused(&key), None);
    assert!(
        runner.seals.take(None).is_none(),
        "the chat is still queued"
    );
    let part = runner.store.read(&key, |tx| tx.closed_session()).unwrap();
    assert!(part.is_none());

    // The next view is the first one with a summary.
    chat.rig.summary_since = chat.rig.version + 1;
    let border = chat.cut(5).await;
    assert!(border > BORDER);
    chat.seal().await;
    holds_from_the_border(&chat, border).await;
}

#[tokio::test]
async fn a_gap_in_the_numbers_is_sealed_as_the_chat_gives_them() {
    let mut chat = after_a_border(2).await;
    let own = numbers(&chat).await;
    let resumes = own.iter().flat_map(|(_, tags)| tags).max().unwrap() + 30;
    let (ordinal, tags) = own.last().unwrap().clone();
    let mut stored = chat.rig.stored();
    Arc::make_mut(&mut stored.views).translated_seed =
        Some(crate::neutral::views::TranslatedSeed {
            cut: "closed_900".into(),
            tail_mid: crate::runner::compaction::rig::mid(chat.rig.next() - 1),
            tail_ordinal: ordinal,
            numbers: tags.first().copied().zip(tags.last().copied()),
            tag_floor: resumes,
        });
    chat.rig
        .compaction()
        .sessions
        .store_for_test()
        .put(&chat.rig.key, &stored)
        .unwrap();
    for row in Shape::Pi.turns(chat.rig.next(), 3, 2, 9_000_000) {
        chat.rig.push(row);
    }
    chat.rig.index();
    let after = numbers(&chat).await;
    let next = after
        .iter()
        .filter(|(at, _)| *at > ordinal)
        .find_map(|(_, tags)| tags.first())
        .unwrap();
    assert_eq!(*next, resumes + 1);

    let border = chat.cut(5).await;
    assert!(border > ordinal, "the cut doesn't reach past the gap");
    chat.seal().await;
    holds_from_the_border(&chat, border).await;
}

#[tokio::test]
async fn a_border_that_cannot_be_read_starts_no_part_at_message_1() {
    let chat = after_a_border(2).await;
    let (runner, key) = (&chat.rig.runner, &chat.rig.key);
    runner
        .store
        .write(key, |tx| {
            tx.tx.execute(
                "UPDATE runner_compaction_session SET views=json_remove(views,'$.border.tag_checkpoint')
                 WHERE session_ref=?1",
                [key],
            )
        })
        .unwrap();
    let refused = runner.closed_part(key);
    assert!(
        matches!(&refused, Err(Stop::Never(_, why)) if why.contains("border")),
        "{refused:?}"
    );
    let part = runner.store.read(key, |tx| tx.closed_session()).unwrap();
    assert!(part.is_none());
}
