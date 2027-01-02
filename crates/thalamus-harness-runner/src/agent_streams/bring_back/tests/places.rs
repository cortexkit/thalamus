//! The store comes from the backup of a computer whose folders aren't this one's.
use super::*;
use crate::agent_data::receive::{test_root, Receiver, TestInventory};
use crate::scope_epochs::{Describe, Described, NoAnswer};
use std::path::Path;
use subc_protocol::{scope::ScopeStamp, Principal};

/// The agent whose project the test registry knows.
const OLD_AGENT: &str = "agent-1";

/// The daemon: the chats' scope, with the folder its owner registered, if it is live.
struct Daemon {
    stamp: Mutex<ScopeStamp>,
    live: AtomicBool,
}

#[async_trait::async_trait]
impl Describe for Daemon {
    async fn describe(&self, _: &Principal, scope_ref: &str) -> Result<Described, NoAnswer> {
        let stamp = self.stamp.lock().unwrap().clone();
        assert_eq!(scope_ref, stamp.scope_ref);
        Ok(Described {
            live: self.live.load(SeqCst).then_some(stamp),
            owner_synced: true,
            owner_configured: true,
            gone: false,
        })
    }
}

/// A computer whose user has another home folder than the lost one's.
struct Elsewhere {
    rig: Rig,
    daemon: Arc<Daemon>,
    /// The home folder of the lost computer. It isn't on this one.
    old_home: PathBuf,
}

impl Elsewhere {
    /// The chats `names`, as the lost computer recorded them, wait on this computer.
    async fn new(names: &[&str]) -> Self {
        let rig = Rig::streaming(names).await;
        let old_home = rig.f._dir.path().join("home-of-the-lost-user");
        let mut stamp = binding("pattern").stamp.unwrap();
        // The scope's epoch rises when its folder is chosen.
        stamp.scope_epoch += 98;
        stamp.workdir = None;
        for name in names {
            rig.change(name, |record| {
                let project = old_home.join("shop").to_str().unwrap().to_owned();
                record.project_root.clone_from(&project);
                record.launch.project_root = project;
                record.content = Some(ContentLocator::Pi {
                    file: old_home.join(format!("data/{name}.jsonl")),
                    session: format!("native-{name}"),
                });
            });
        }
        let mut this = Self {
            rig,
            daemon: Arc::new(Daemon {
                stamp: Mutex::new(stamp),
                live: AtomicBool::new(false),
            }),
            old_home,
        };
        this.rig.lose(names);
        this.connect();
        this
    }

    /// What a start of the module connects a runner with.
    fn connect(&self) {
        let runner = &self.rig.f.runner;
        runner
            .daemon_upgrade
            .scopes
            .ask_through(self.daemon.clone());
        *self.rig.f.host.chat_files.lock().unwrap() = Some(self.files());
    }

    fn files(&self) -> PathBuf {
        PathBuf::from(self.rig.folder("chats"))
    }

    /// The scope's owner registered `folder` for it on this computer.
    fn scope(&self, folder: &str) {
        self.daemon.stamp.lock().unwrap().workdir = Some(folder.to_owned());
        self.daemon.live.store(true, SeqCst);
    }

    /// The agent's project has these folders here.
    fn project(&self, folders: &[&str]) {
        let registry = TestInventory {
            roots: folders.iter().map(|at| test_root(at, "bound")).collect(),
            resolves: "the-project",
        };
        let root = self.rig.f._dir.path();
        self.rig.f.runner.set_move_receiver(Receiver::new(
            root,
            self.rig.door.clone(),
            Arc::new(registry),
            None,
        ));
    }

    fn record(&self, name: &str) -> SessionRecord {
        let found = self.rig.f.runner.session(&reference(name)).unwrap();
        found.unwrap()
    }

    fn whole(&self, name: &str) -> bool {
        std::fs::read_to_string(self.files().join(format!("native-{name}.jsonl")))
            .is_ok_and(|text| text == format!("{{\"chat\":\"{name}\"}}\n"))
    }

    /// Whether the store's index of chats' files says that the chat is at or below `path`.
    fn is_listed_at(&self, name: &str, path: &Path) -> bool {
        let find = |conn: &Connection| {
            conn.query_row(
                "SELECT locator FROM harness_runner_content_source WHERE session_ref=?1",
                [reference(name)],
                |row| row.get(0),
            )
        };
        let locator: String = self.rig.f.store.with_read(find).unwrap();
        // As JSON writes it: on Windows each `\` is doubled.
        locator.contains(json!(path).to_string().trim_matches('"'))
    }
}

#[tokio::test]
async fn a_chat_of_another_computer_comes_back_in_this_ones_places() {
    let mut there = Elsewhere::new(&["a", "b"]).await;
    let before = there.rig.streams(&["a", "b"]);
    let folder = there.rig.folder("work/shop");
    there.scope(&folder);
    assert_eq!(there.rig.work(&there.rig.worker()).await, None);
    for name in ["a", "b"] {
        assert!(there.whole(name), "{name}");
        let record = there.record(name);
        assert_eq!(record.project_root, folder);
        assert_eq!(record.launch.project_root, folder);
        let file = there.files().join(format!("native-{name}.jsonl"));
        assert_eq!(
            record.content,
            Some(ContentLocator::Pi {
                file: file.clone(),
                session: format!("native-{name}")
            })
        );
        assert!(there.is_listed_at(name, &file));
        assert!(!there.rig.f.runner.is_returning(&reference(name)));
    }
    assert!(!there.old_home.exists());
    let declared = there.rig.f.host.declared.lock().unwrap().clone();
    assert_eq!(
        declared,
        [reference("b"), reference("a")],
        "the newest first"
    );

    // The next backup goes on in the same stream, from the file's new place.
    let file = there.files().join("native-a.jsonl");
    let mut more = std::fs::read(&file).unwrap();
    more.extend_from_slice(b"{\"next\":1}\n");
    std::fs::write(&file, &more).unwrap();
    let mut producer = there.rig.producer(true);
    producer.settle().await;
    assert_eq!(producer.stopped(&reference("a")), None);
    let mut expected = before[0].1.clone();
    expected.extend(crate::agent_streams::frame::encode(
        crate::agent_streams::frame::Kind::FileAppend,
        b"{\"next\":1}\n",
    ));
    assert_eq!(
        there.rig.streams(&["a", "b"]),
        [(0, expected), before[1].clone()]
    );
    assert!(!there.rig.start(false), "nothing waits after a restart");
}

#[tokio::test]
async fn a_chat_without_a_folder_waits_until_one_is_chosen() {
    let there = Elsewhere::new(&["a"]).await;
    let rig = &there.rig;
    let old = there.old_home.join("shop");
    let old = old.to_str().unwrap();
    let worker = rig.worker();
    assert_eq!(rig.work(&worker).await, Some(FOLDER));
    assert_eq!(rig.door.calls("session.read"), 0, "nothing is downloaded");
    let refused = rig.send("a").await.unwrap_err();
    assert_eq!(refused.code, "session_restoring");
    assert!(refused.message.starts_with("Choose a folder for this chat"));
    assert!(refused.message.contains(old));
    let detail = refused.detail.unwrap();
    assert_eq!(detail["reason"], "needs_folder");
    assert_eq!(detail["folder"], old);
    assert!(detail["retry_after_ms"].as_u64().unwrap() > 0);
    let health = rig.health(&worker);
    assert_eq!(health.failed, None, "it is no failure");
    assert_eq!(health.chats["needs_folder"], 1);
    assert_eq!(health.chats["waiting"], 0);
    assert_eq!(there.record("a").project_root, old);
    assert_eq!(std::fs::read_dir(there.files()).unwrap().count(), 0);

    // Somebody who opens the chat has it looked at again at once.
    let folder = rig.folder("chosen");
    there.scope(&folder);
    assert_eq!(rig.work(&worker).await, None);
    assert!(there.whole("a"));
    assert_eq!(there.record("a").project_root, folder);
}

#[tokio::test]
async fn a_chosen_return_folder_survives_restart_takes_priority_and_is_due_now() {
    let mut there = Elsewhere::new(&["a"]).await;
    let reference = reference("a");
    assert_eq!(there.rig.work(&there.rig.worker()).await, Some(FOLDER));
    let folder = there.rig.folder("chosen");
    let spelled = Path::new(&folder).join("../chosen");
    let runner = &there.rig.f.runner;
    runner
        .choose_return_folder(&reference, &spelled)
        .await
        .unwrap();
    let row = there.rig.row("a").unwrap();
    assert_eq!(row.chosen_folder.as_deref(), Some(folder.as_str()));
    assert_eq!(row.due, 0);
    assert_eq!(
        runner.check_returning_for_test(&reference).detail.unwrap()["reason"],
        "restoring"
    );

    // Both the live scope and the recorded folder now exist, but neither was chosen.
    there.scope(&there.rig.folder("scope"));
    std::fs::create_dir_all(there.old_home.join("shop")).unwrap();
    assert!(there.rig.start(false));
    there.connect();
    assert_eq!(there.rig.work(&there.rig.worker()).await, None);
    assert!(there.whole("a"));
    assert_eq!(there.record("a").project_root, folder);
}

/// The state outlives a restart, and the chat is looked at again by itself.
#[tokio::test]
async fn a_chat_without_a_folder_is_looked_at_again_every_minute_and_when_an_agent_comes() {
    for notice in [false, true] {
        let mut there = Elsewhere::new(&["a"]).await;
        assert_eq!(there.rig.work(&there.rig.worker()).await, Some(FOLDER));
        assert!(there.rig.start(false));
        there.connect();
        let told = |there: &Elsewhere| {
            let runner = &there.rig.f.runner;
            runner.check_returning_for_test(&reference("a")).detail
        };
        assert_eq!(told(&there).unwrap()["reason"], "needs_folder");
        there.scope(&there.rig.folder("chosen"));
        let worker = there.rig.worker();
        assert!(there.rig.work(&worker).await.is_some(), "it isn't due yet");
        if notice {
            worker.moved.store(true, SeqCst);
        } else {
            there.rig.f.clock.fetch_add(FOLDER, SeqCst);
        }
        assert_eq!(there.rig.work(&worker).await, None, "{notice}");
        assert!(there.whole("a"));
    }
}

#[tokio::test]
async fn the_scopes_folder_comes_before_the_projects_and_that_before_the_recorded_one() {
    const GONE: &str = "/no/such/folder/on/this/computer";
    // The live scope's folder, the project's folders, whether the recorded folder is here, and
    // the folder the chat gets.
    type Case<'a> = (Option<&'a str>, &'a [&'a str], bool, Option<&'a str>);
    let cases: &[Case] = &[
        (Some("scope"), &["project-a"], true, Some("scope")),
        (
            Some("scope"),
            &["project-a", "project-b"],
            true,
            Some("scope"),
        ),
        (Some("scope"), &[], false, Some("scope")),
        (Some(GONE), &["project-a"], true, Some("project-a")),
        (Some(GONE), &[], true, Some("recorded")),
        (Some(GONE), &[], false, None),
        (None, &["project-a"], true, Some("project-a")),
        (None, &["project-a"], false, Some("project-a")),
        (None, &[], true, Some("recorded")),
        (None, &["project-a", "project-b"], false, Some("project-a")),
        (None, &[], false, None),
    ];
    for (scope, project, recorded, expected) in cases {
        let case = format!("{scope:?} {project:?} {recorded}");
        let there = Elsewhere::new(&["a"]).await;
        let old = there.old_home.join("shop");
        if *recorded {
            std::fs::create_dir_all(&old).unwrap();
        }
        match scope {
            Some(GONE) => there.scope(GONE),
            Some(name) => there.scope(&there.rig.folder(name)),
            None => {
                // Whatever a scope that isn't live was registered with last says nothing.
                there.scope(&there.rig.folder("scope"));
                there.daemon.live.store(false, SeqCst);
            }
        }
        let folders: Vec<_> = project.iter().map(|name| there.rig.folder(name)).collect();
        there.project(&folders.iter().map(String::as_str).collect::<Vec<_>>());
        there.agents_chat();
        let expected = expected.map(|name| match name {
            "recorded" => old.to_str().unwrap().to_owned(),
            name => there.rig.folder(name),
        });
        let left = there.rig.work(&there.rig.worker()).await;
        let Some(expected) = expected else {
            assert_eq!(left, Some(FOLDER), "{case}");
            assert_eq!(there.rig.door.calls("session.read"), 0, "{case}");
            continue;
        };
        assert_eq!(left, None, "{case}");
        assert_eq!(there.record("a").project_root, expected, "{case}");
        assert!(there.whole("a"), "{case}");
    }
}

impl Elsewhere {
    /// Chat `a` is the one of an agent that lives here by now.
    fn agents_chat(&self) {
        self.change_waiting(|record| {
            record.launch.agent = Some(OLD_AGENT.into());
            record.retention_policy = None;
        });
        let here = json!({"state":"here", "epoch":4, "agent_id":OLD_AGENT});
        self.rig.residence("a", Ok(here));
    }

    /// Change the record of chat `a`, which nobody may write to while the chat waits.
    fn change_waiting(&self, change: impl FnOnce(&mut SessionRecord)) {
        let mut record = self.record("a");
        change(&mut record);
        let record = serde_json::to_string(&record).unwrap();
        self.rig
            .f
            .store
            .with_conn_fenced(|tx| {
                tx.execute(
                    "UPDATE harness_runner_session SET record=?2, updated_at=updated_at+1
                     WHERE session_ref=?1",
                    params![reference("a"), record],
                )
            })
            .unwrap();
    }
}

/// A quick session belongs to no agent. Its scope names the project, and it takes that
/// project's folder here, the first in order when none is like the one it had. Without a
/// project it waits, whatever folders others have.
#[tokio::test]
async fn a_quick_session_takes_a_folder_of_the_project_that_its_scope_names() {
    for (project, folders, comes) in [
        (Some("the-project"), &["project-a"][..], true),
        (Some("the-project"), &["project-a", "project-b"], true),
        (Some("one-without-a-folder"), &["project-a"], false),
        (None, &["project-a"], false),
    ] {
        let there = Elsewhere::new(&["a"]).await;
        there.change_waiting(|record| {
            record.launch.scope.as_mut().unwrap().project_id = project.map(str::to_owned);
        });
        let folders: Vec<_> = folders.iter().map(|name| there.rig.folder(name)).collect();
        there.project(&folders.iter().map(String::as_str).collect::<Vec<_>>());
        let left = there.rig.work(&there.rig.worker()).await;
        assert_eq!(left, (!comes).then_some(FOLDER), "{project:?} {folders:?}");
        if comes {
            assert_eq!(there.record("a").project_root, folders[0]);
            assert!(there.whole("a"));
        }
    }
}

#[tokio::test]
async fn a_stop_between_the_new_places_and_the_data_is_made_good() {
    let mut there = Elsewhere::new(&["a"]).await;
    let folder = there.rig.folder("work");
    there.scope(&folder);
    there
        .rig
        .door
        .refuse_next("session.read", "unavailable", Value::Null);
    assert_eq!(there.rig.work(&there.rig.worker()).await, Some(AWAY));
    let placed = there.record("a");
    assert_eq!(placed.project_root, folder, "the record comes first");
    assert!(there.is_listed_at("a", &there.files()));
    assert!(!there.whole("a"));

    // The folder is chosen anew before the data are there.
    assert!(there.rig.start(false));
    there.connect();
    let other = there.rig.folder("other");
    there.scope(&other);
    there.rig.f.clock.fetch_add(AWAY, SeqCst);
    assert_eq!(there.rig.work(&there.rig.worker()).await, None);
    assert!(there.whole("a"));
    let back = there.record("a");
    assert_eq!(back.project_root, other);
    assert_eq!(back.content, placed.content);
    assert!(!there.old_home.exists());
}

/// A chat that gets its places has none of its messages here yet, so nobody may take it for one
/// whose messages are being taken in.
#[tokio::test]
async fn a_chat_that_gets_its_places_is_not_being_taken_in_yet() {
    let there = Elsewhere::new(&["a"]).await;
    there.scope(&there.rig.folder("work"));
    let seen = Arc::new(Mutex::new(Vec::new()));
    let runner = Arc::downgrade(&there.rig.f.runner);
    let noted = seen.clone();
    *there.rig.f.host.on_owner_asked.lock().unwrap() = Some(Box::new(move || {
        let runner = runner.upgrade().unwrap();
        let taken_in = runner.store.cuts.gate.settling(&reference("a"));
        noted.lock().unwrap().push(taken_in);
    }));
    assert_eq!(there.rig.work(&there.rig.worker()).await, None);
    *there.rig.f.host.on_owner_asked.lock().unwrap() = None;
    assert_eq!(*seen.lock().unwrap(), [false]);
}

/// Only the data were lost: everything that is written about the chat stays as it was.
#[tokio::test]
async fn a_chat_that_comes_back_on_its_own_computer_keeps_every_row() {
    let mut rig = Rig::streaming(&["pattern"]).await;
    rig.lose(&["pattern"]);
    let mut before = rig.records("pattern");
    assert!(before.remove("harness_runner_bring_back").is_some());
    assert!(before.contains_key("harness_runner_session"));
    rig.f
        .runner
        .set_harness_move_root(rig.f._dir.path().to_path_buf());
    let fetched_at = rig.f.runner.now() as i64;
    assert_eq!(rig.work(&rig.worker()).await, None);
    assert!(rig.whole("pattern"));
    let mut after = rig.records("pattern");
    assert_eq!(after.remove("harness_runner_fetched"), Some(vec![format!(
        "[Text({:?}), Text(\"pi\"), Text(\"pattern.jsonl\"), Text(\"native-pattern\"), Integer({fetched_at})]",
        reference("pattern"),
    )]));
    assert_eq!(after, before);
}

/// A line of a Pi session file.
fn entry(id: &str, message: Value) -> Value {
    json!({"type": "message", "id": id, "parentId": null,
        "timestamp": "2026-10-31T10:00:00.000Z", "message": message})
}

pub(super) fn user(id: &str, text: &str) -> Value {
    let content = json!([{"type": "text", "text": text}]);
    entry(
        id,
        json!({"role": "user", "content": content, "timestamp": 1}),
    )
}

fn assistant(id: &str, content: Value, stop: &str) -> Value {
    entry(
        id,
        json!({"role": "assistant", "content": content, "api": "a", "provider": "p",
            "model": "m", "usage": {}, "stopReason": stop, "timestamp": 1}),
    )
}

/// The backup's copy of the store is older than the chat's stream: what was said in between is
/// in the chat's file only.
#[tokio::test]
async fn what_was_said_after_the_stores_backup_is_there_and_starts_nothing() {
    let mut rig = Rig::streaming(&["pattern"]).await;
    let session = reference("pattern");
    rig.lose(&["pattern"]);
    let runs = |rig: &Rig| -> Vec<String> {
        let store = &rig.f.runner.store;
        let runs: Vec<crate::runner::RunRecord> =
            store.read(&session, |tx| tx.run_summaries()).unwrap();
        runs.into_iter().map(|run| run.run_id).collect()
    };
    let before = runs(&rig);
    assert_eq!(before.len(), 1);
    let call = |id: &str| json!({"type": "toolCall", "id": id, "name": "read", "arguments": {}});
    let result = json!({"role": "toolResult", "toolCallId": "call-1", "toolName": "read",
        "content": [{"type": "text", "text": "x says hello"}], "isError": false, "timestamp": 1});
    let history = vec![
        user("late-1", "What is in x?"),
        assistant("late-2", json!([call("call-1")]), "toolUse"),
        entry("late-3", result),
        assistant(
            "late-4",
            json!([{"type": "text", "text": "I read it."}]),
            "stop",
        ),
        user("late-5", "And in y?"),
        // The computer was lost in the middle of this answer.
        assistant(
            "late-6",
            json!([{"type": "text", "text": "I was about to"}, call("call-2")]),
            "toolUse",
        ),
    ];
    // A chat whose file can't be read stays closed, and says that it isn't back.
    let host = rig.f.host.clone();
    host.stored_history
        .lock()
        .unwrap()
        .insert(session.clone(), history);
    host.fail_stored_history.store(true, SeqCst);
    let worker = rig.worker();
    assert_eq!(rig.work(&worker).await, Some(FIRST_PAUSE));
    assert!(rig.whole("pattern"), "the data are there already");
    let told = rig.f.runner.check_returning_for_test(&session);
    assert_eq!(told.detail.unwrap()["reason"], "failing");
    let failed = rig.health(&worker).failed.unwrap();
    assert!(failed.contains("session_intake_failed"), "{failed}");
    let launches = host.launches.lock().unwrap().len();
    let calls = rig.f.provider.requests.lock().unwrap().len();

    host.fail_stored_history.store(false, SeqCst);
    rig.f.clock.fetch_add(FIRST_PAUSE, SeqCst);
    let downloads = rig.door.calls("session.read");
    let left = rig.work(&worker).await;
    assert_eq!(left, None, "{:?}", rig.health(&worker));
    assert_eq!(rig.door.calls("session.read"), downloads);
    assert_eq!(runs(&rig), before, "no run starts");
    assert_eq!(
        host.launches.lock().unwrap().len(),
        launches,
        "nor a process"
    );
    assert_eq!(
        rig.f.provider.requests.lock().unwrap().len(),
        calls,
        "nor a call"
    );

    let stored = rig.f.runner.stored_mids(&session).unwrap();
    let late: Vec<&String> = stored.iter().skip_while(|mid| *mid != "late-1").collect();
    let expected = ["late-1", "late-2", "late-3", "late-4", "late-5", "late-6"];
    assert_eq!(late, expected, "{stored:?}");
}
