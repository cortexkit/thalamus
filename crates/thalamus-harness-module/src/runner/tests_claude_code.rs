//! A Claude Code session's entries through the runner: the host hands the messages of
//! the newest model request in the session file to the runner, which keeps only their
//! index (ids, numbers, digests) and reads each body back from the file. The bodies name
//! no id (`anthropic-messages`), so window ingest, reads and history must all use the id
//! the index holds, the one the host gave each message.
use super::*;
use crate::claude_code::journal::Journal;
use thalamus_harness::contract::SessionId;

const SESSION: &str = include_str!("../claude_code/fixtures/session-2.1.318.jsonl");

/// Where the capture's `--resume` began: the lines before it are the first process's.
fn before_resume() -> String {
    let at = SESSION
        .lines()
        .position(|line| line.contains("No response requested."))
        .expect("the resumed process's first row");
    // The rows before that one, up to the last line the first process wrote.
    let lines: Vec<&str> = SESSION.lines().collect();
    let end = lines[..at]
        .iter()
        .rposition(|line| line.contains("\"type\":\"cost-state\""))
        .expect("the first process's last line");
    lines[..=end].join("\n") + "\n"
}

struct Rig {
    _dir: tempfile::TempDir,
    _f: tests::Fixture,
    runner: Arc<Runner>,
    host: Arc<crate::claude_code::host::ClaudeCodeHost>,
    binding: Binding,
    key: String,
    handle: SessionId,
    file: std::path::PathBuf,
}

impl Rig {
    /// A Claude Code session registered with a host whose session file holds `text`. No
    /// Claude Code runs: the host only reads the file.
    async fn new(text: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let project = dir.path().join("project");
        std::fs::create_dir_all(&project).unwrap();
        let f = tests::fixture();
        let owner = tests::owner();
        f.call(
            &owner,
            "session.send",
            json!({"prompt":"template","send_id":"template",
            "model":{"provider":"anthropic","model":"claude-haiku-5-5"}}),
        )
        .await
        .unwrap();
        let mut session = f
            .runner
            .session(&owner.session_ref().unwrap())
            .unwrap()
            .unwrap();
        let mut binding = owner;
        binding.identity.harness = crate::claude_code::HARNESS.into();
        let reference = binding.session_ref().unwrap();
        let host = crate::claude_code::host::ClaudeCodeHost::new(
            f.ledger.clone(),
            crate::claude_code::Config {
                executable: "/nonexistent/claude".into(),
                version: crate::claude_code::process::PINNED_VERSION.into(),
                plugin: None,
            },
            dir.path(),
        );
        let open_id = uuid::Uuid::new_v4();
        // A session the host ran before: its folder exists, so launching it (as after a
        // module restart) asks nothing of the Claude Code executable.
        std::fs::create_dir_all(
            dir.path()
                .join("claude-code/sessions")
                .join(open_id.to_string()),
        )
        .unwrap();
        let launch = host::Launch {
            session_ref: reference.clone(),
            project_root: project.to_string_lossy().into_owned(),
            model: Some(crate::management::OpenModel {
                id: "claude-haiku-5-5".into(),
                provider: "anthropic".into(),
            }),
            variant: None,
            bootstrap: Default::default(),
            selections: Default::default(),
            scope: None,
            native_id: None,
            open_id,
            no_tools: false,
            submit: None,
            agent: None,
        };
        let key = "claude-code-key".to_owned();
        let launched = host::Host::launch(host.as_ref(), &key, &launch, None)
            .await
            .unwrap();
        let Some(store::harness_content::ContentLocator::ClaudeCode { file, .. }) =
            launched.content.clone()
        else {
            panic!("a Claude Code session names its session file");
        };
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(&file, text).unwrap();
        session.harness = crate::claude_code::HARNESS.into();
        session.head = false;
        session.key = key.clone();
        session.host = Some(launched.session.clone());
        session.lineage_generation = 1;
        session.lineage = crate::runner::lineage::lineage_id(&reference, 1);
        session.launch = launch.into();
        f.runner
            .store
            .write(&reference, |tx| {
                tx.put_session(&session, 1_000_000)?;
                tx.put_content_locator(launched.content.as_ref().unwrap())?;
                tx.create_lineage(&session.lineage)?;
                Ok(())
            })
            .unwrap();
        let tick = f.clock.clone();
        let runner = Runner::with_hosts_and_clock(
            f.store.clone(),
            crate::high_water::test_handle(&f.store),
            f.ledger.clone(),
            BTreeMap::from([(
                crate::claude_code::HARNESS.into(),
                host.clone() as Arc<dyn host::Host>,
            )]),
            None,
            Arc::new(move || tick.load(std::sync::atomic::Ordering::SeqCst)),
        )
        .unwrap();
        host.attach_runner(&runner);
        Self {
            _dir: dir,
            _f: f,
            runner,
            host,
            binding,
            key,
            handle: launched.session.id,
            file,
        }
    }

    fn reference(&self) -> String {
        self.binding.session_ref().unwrap()
    }

    /// Let the host take in what its session file holds now.
    async fn catch_up(&self) {
        host::Host::catch_up(self.host.as_ref(), &self.key, &self.handle)
            .await
            .unwrap();
    }

    async fn call(&self, method: &str, params: Value) -> Value {
        let body = serde_json::to_vec(&json!({"method": method, "params": params})).unwrap();
        let reply = self
            .runner
            .dispatch(&self.binding, &body)
            .await
            .unwrap_or_else(|refusal| panic!("{method}: {refusal:?}"));
        serde_json::from_str(&reply).unwrap()
    }

    /// The entries a reader of the session file whole gives, with the newest request's
    /// answer (the session is idle).
    fn journal_entries(&self) -> Vec<crate::claude_code::journal::EntryRef> {
        let mut journal = Journal::new(&self.file);
        journal.refresh().unwrap();
        journal.entries(true).unwrap()
    }
}

fn mids(page: &Value) -> Vec<String> {
    page["messages"]
        .as_array()
        .unwrap_or_else(|| panic!("not a page: {page}"))
        .iter()
        .map(|m| m["mid"].as_str().unwrap().to_owned())
        .collect()
}

/// Window ingest, `session.read` and `session.history` (raw and display) name every
/// entry by the id the host gave it, and serve the body read back from the file.
#[tokio::test]
async fn reads_history_and_ingest_agree_on_each_entrys_id() {
    let rig = Rig::new(SESSION).await;
    rig.catch_up().await;
    let expected = rig.journal_entries();
    assert_eq!(expected.len(), 13, "twelve messages and the newest answer");
    let ids: Vec<String> = expected.iter().map(|e| e.mid.clone()).collect();
    // Window ingest stored them under those ids, in that order.
    assert_eq!(rig.runner.stored_mids(&rig.reference()).unwrap(), ids);
    let read = rig
        .call("session.read", json!({"from_ordinal": 1, "limit": 50}))
        .await;
    assert_eq!(mids(&read), ids, "session.read");
    let ordinals: Vec<u64> = read["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["ordinal"].as_u64().unwrap())
        .collect();
    assert_eq!(ordinals, (1..=13).collect::<Vec<u64>>());
    // Each body is the message as the request sent it, read back from the file.
    let mut journal = Journal::new(&rig.file);
    journal.refresh().unwrap();
    let wanted: Vec<&str> = ids.iter().map(String::as_str).collect();
    let bodies = journal.bodies(&wanted).unwrap();
    for entry in read["messages"].as_array().unwrap() {
        let mid = entry["mid"].as_str().unwrap();
        assert_eq!(entry["message"], bodies[mid], "{mid}");
    }
    assert_eq!(
        read["messages"][0]["message"]["content"],
        "[[script:tt-echo]] call echo please"
    );
    assert_eq!(read["messages"][2]["message"]["content"][1]["name"], "echo");
    let history = rig.call("session.history", json!({"limit": 50})).await;
    assert_eq!(mids(&history), ids, "session.history");
    let display = rig
        .call("session.history", json!({"limit": 50, "form": "display"}))
        .await;
    assert_eq!(mids(&display), ids, "display rows");
    let roles: Vec<&str> = display["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["row"]["role"].as_str().unwrap())
        .collect();
    assert_eq!(
        roles,
        [
            "user",
            "system",
            "assistant",
            "user",
            "assistant",
            "user",
            "assistant",
            "user",
            "assistant",
            "user",
            "assistant",
            "user",
            "assistant"
        ]
    );
    // A second pass over an unchanged file stores nothing twice.
    rig.catch_up().await;
    assert_eq!(rig.runner.stored_mids(&rig.reference()).unwrap(), ids);
}

/// After an interrupt Claude Code merges the stopped prompt with the record of the
/// interruption into one message. The entries before it keep their ids and numbers on a
/// new history line; the merged message and what follows are stored after them.
#[tokio::test]
async fn a_rewritten_newest_message_keeps_what_came_before() {
    let rig = Rig::new(&before_resume()).await;
    rig.catch_up().await;
    let first = rig.runner.stored_mids(&rig.reference()).unwrap();
    assert_eq!(first.len(), 10, "the interrupted request's messages");
    let head = rig.call("session.head", json!({})).await;
    std::fs::write(&rig.file, SESSION).unwrap();
    rig.catch_up().await;
    let now = rig.runner.stored_mids(&rig.reference()).unwrap();
    let expected: Vec<String> = rig.journal_entries().into_iter().map(|e| e.mid).collect();
    assert_eq!(now, expected);
    assert_eq!(
        now[..9],
        first[..9],
        "the messages before the merge keep their ids"
    );
    assert_ne!(now[9], first[9], "the stopped prompt was merged");
    let after = rig.call("session.head", json!({})).await;
    assert!(
        after["history_version"].as_u64() > head["history_version"].as_u64(),
        "{head} then {after}"
    );
    let read = rig
        .call("session.read", json!({"from_ordinal": 1, "limit": 50}))
        .await;
    assert_eq!(mids(&read), expected);
    assert_eq!(
        read["messages"][9]["message"]["content"][1]["text"],
        "[Request interrupted by user]"
    );
}
