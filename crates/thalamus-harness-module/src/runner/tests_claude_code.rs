//! A Claude Code session's entries through the runner: the host hands the messages of
//! the newest model request in the session file to the runner, which keeps only their
//! index (ids, numbers, digests) and reads each body back from the file. The bodies are
//! bare Messages API messages (`{role, content}`, the `anthropic-messages` serializer
//! profile), which name no id, so window ingest, reads and history must all use the id
//! the index holds, the one the host gave each message.
use super::*;
use crate::claude_code::journal::Journal;
use crate::neutral::reply_text::Cleaning;
use crate::sqlite_integer::{read_u64, sql_i64};
use crate::RunnerAssembly;
use serde_json::json;
use thalamus_harness::contract::SessionId;

mod attest;
mod forks;
mod host_parts;
mod idle_stop;
mod joined_senders;
mod kit;
mod limits;
mod live;
mod media;
#[cfg(unix)]
mod not_delivered;
mod notices;
mod reminder_evidence;
mod retention;
mod sealed_idle;
mod step_cost;
mod stop_all;
mod switched_off;
mod tool_calls;
mod tools;
mod turn_receipt;
mod untaken_steers;
mod uploads;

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
    _f: stand_in::Fixture,
    runner: Arc<Runner>,
    host: Arc<crate::claude_code::host::ClaudeCodeHost>,
    binding: Binding,
    key: String,
    handle: SessionId,
    file: std::path::PathBuf,
}

/// A Claude Code host's configuration naming no executable: the rig's host only reads
/// session files.
fn config() -> crate::claude_code::Config {
    crate::claude_code::Config {
        fork_tools: false,
        executable: "/nonexistent/claude".into(),
        version: crate::claude_code::process::PINNED_VERSION.into(),
        plugin: Some(
            std::path::PathBuf::from(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../thalamus-harness-module"
            ))
            .join("../../claude-code-plugin/thalamus"),
        ),
    }
}

/// The module root under scratch folder `dir`, as production keeps it under the data home:
/// `<data home>/thalamus-harness`.
fn module_root(dir: &std::path::Path) -> std::path::PathBuf {
    dir.join("thalamus-harness")
}

impl Rig {
    /// A Claude Code session registered with a host whose session file holds `text`. No
    /// Claude Code runs: the host only reads the file.
    async fn new(text: &str) -> Self {
        Self::named(text, None).await
    }

    /// [`Self::new`], for the session `name` names when given: a test that marks its
    /// session for a host's or runner's test hooks, which are kept by session reference,
    /// names its own so that tests running alongside never meet those marks.
    async fn named(text: &str, name: Option<&str>) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let project = dir.path().join("project");
        std::fs::create_dir_all(&project).unwrap();
        let f = stand_in::fixture();
        let owner = stand_in::owner();
        f.call(
            &owner,
            "session.send",
            json!({"prompt":"template","send_id":"template",
            "model":{"provider":"anthropic","model":"claude-haiku-5-5"}}),
        )
        .await
        .unwrap();
        f.handover_finished(&owner.session_ref().unwrap()).await;
        let mut session = f
            .runner
            .session(&owner.session_ref().unwrap())
            .unwrap()
            .unwrap();
        let mut binding = owner;
        binding.identity.harness = crate::runner::host::CLAUDE_CODE.into();
        if let Some(name) = name {
            binding.identity.session = name.into();
        }
        let reference = binding.session_ref().unwrap();
        let root = module_root(dir.path());
        let host = crate::claude_code::host::ClaudeCodeHost::new(f.ledger.clone(), config(), &root);
        let open_id = uuid::Uuid::new_v4();
        // A session the host ran before: its folder exists, so launching it (as after a
        // module restart) asks nothing of the Claude Code executable.
        std::fs::create_dir_all(root.join("claude-code/sessions").join(open_id.to_string()))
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
            host_text_rules: None,
            private_host_paths: None,
            open_surface: None,
            server: None,
            owner_session: None,
            owner_principal: None,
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
        session.harness = crate::runner::host::CLAUDE_CODE.into();
        session.head = false;
        session.key = key.clone();
        session.host = Some(launched.session.clone());
        session.lineage_generation = 1;
        session.lineage = crate::runner::lineage::lineage_id(&reference, 1);
        session.launch = launch;
        f.runner
            .store
            .write(&reference, |tx| {
                tx.put_session(&session, 1_000_000)?;
                tx.put_content_locator(launched.content.as_ref().unwrap())?;
                tx.create_lineage(&session.lineage)?;
                Ok(())
            })
            .unwrap();
        let runner = Self::runner_over(&f, &host);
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

    /// The module root the rig's Claude Code host keeps its folder in, `<scratch>/thalamus-harness`,
    /// so the data home Astrocyte's acknowledgement file is looked for in is the rig's own.
    fn root(&self) -> std::path::PathBuf {
        module_root(self._dir.path())
    }

    /// A runner over the rig's store with `host` as its Claude Code host, attached to it,
    /// as a module start brings them up.
    fn runner_over(
        f: &stand_in::Fixture,
        host: &Arc<crate::claude_code::host::ClaudeCodeHost>,
    ) -> Arc<Runner> {
        let tick = f.clock.clone();
        let runner = Runner::with_hosts_and_clock(
            f.store.clone(),
            crate::high_water::test_handle(&f.store),
            f.ledger.clone(),
            BTreeMap::from([(
                crate::runner::host::CLAUDE_CODE.into(),
                host.clone() as Arc<dyn host::Host>,
            )]),
            None,
            Arc::new(move || tick.load(std::sync::atomic::Ordering::SeqCst)),
        )
        .unwrap();
        host.attach_runner(&runner);
        runner
    }

    /// The module restarted: a new host and runner over the same store take the session
    /// up again, knowing nothing of what the ones before read.
    async fn restart(&mut self) {
        self.host.shutdown().await;
        let host = crate::claude_code::host::ClaudeCodeHost::new(
            self._f.ledger.clone(),
            config(),
            &self.root(),
        );
        let launch = self
            .runner
            .session(&self.reference())
            .unwrap()
            .unwrap()
            .launch;
        let launched = host::Host::launch(host.as_ref(), &self.key, &launch, None)
            .await
            .unwrap();
        let runner = Self::runner_over(&self._f, &host);
        self.host = host;
        self.runner = runner;
        self.handle = launched.session.id;
    }

    /// The module stopped, and started again with nothing taking the session up: a new
    /// host and runner over the same store and folders, as after a restart that finds the
    /// session expired.
    async fn restart_without_the_session(&mut self) {
        self.host.shutdown().await;
        let host = crate::claude_code::host::ClaudeCodeHost::new(
            self._f.ledger.clone(),
            config(),
            &self.root(),
        );
        let runner = Self::runner_over(&self._f, &host);
        self.host = host;
        self.runner = runner;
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

    async fn handover_finished(&self) {
        drop(self.runner.send_gate(&self.reference()).await);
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

#[tokio::test]
async fn step_message_id_matches_the_claude_reply_served_by_session_read() {
    let user = says("user", "answer please");
    let mut request: Value =
        serde_json::from_str(&request("r-message-id", None, 0, &[&user])).unwrap();
    request["timestamp"] = json!("2026-01-01T00:00:00.123Z");
    request["params"] = json!({"model": "claude-from-journal"});
    let mut answer: Value = serde_json::from_str(&facts_row(
        "msg_reply",
        json!([{"type":"text","text":"answer"}]),
        2,
        "end_turn",
        12,
        3,
    ))
    .unwrap();
    answer["requestRef"] = json!("r-message-id");
    let rig = Rig::new(&format!(
        "{}\n{request}\n{answer}\n",
        json!({"type":"user", "message":user})
    ))
    .await;
    own_fact_turn(&rig, &user);
    let publisher = crate::session_events::Publisher::open(
        rig._f.store.clone(),
        &crate::health::Health::default(),
    )
    .unwrap();
    rig.runner.set_step_publisher(publisher.clone());
    rig.catch_up().await;
    let page = rig
        .call("session.read", json!({"from_ordinal": 0, "limit": 50}))
        .await;
    let reply = page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["mid"] == "msg_reply")
        .unwrap();
    let notices = publisher.pending_for_test(1).await;
    let notice = notices
        .iter()
        .find(|notice| notice.event_name == crate::session_events::STEP_FINISHED)
        .unwrap();
    let hint = cortexkit_role_llm_runner::step_events::decode_step_finished(
        &notice.subject_for("acme", crate::MODULE_ID).unwrap(),
        notice.body.as_bytes(),
    )
    .unwrap();
    assert_eq!(hint.message_id.as_deref(), reply["mid"].as_str());
}

#[tokio::test]
async fn turn_ended_names_the_provider_mid_after_a_claude_code_rekey() {
    let user = says("user", "Please reply");
    let mid = "msg_rekeyed";
    let mut answer: Value = serde_json::from_str(&facts_row(
        mid,
        says("assistant", "Reply")["content"].clone(),
        1,
        "end_turn",
        11,
        7,
    ))
    .unwrap();
    answer["requestRef"] = json!("rekey-request");
    let text = format!(
        "{}\n{}\n{answer}\n",
        json!({"type":"user","message":user}),
        request("rekey-request", None, 0, &[&user]),
    );
    let rig = Rig::named(&text, Some("rekey-turn-reference")).await;
    let reference = rig.reference();
    let mut session = rig.runner.session(&reference).unwrap().unwrap();
    session.session.clone_from(&rig.binding.identity.session);
    rig.runner
        .store
        .write(&reference, |tx| tx.put_session(&session, 1_000_000))
        .unwrap();
    let run_id = "rekey-run";
    own_fact_turn_as(&rig, &user, run_id);
    crate::claude_code::host::HASH_IDS
        .lock()
        .unwrap()
        .insert(reference.clone());
    rig.catch_up().await;
    crate::claude_code::host::HASH_IDS
        .lock()
        .unwrap()
        .remove(&reference);

    let entry = rig
        .journal_entries()
        .into_iter()
        .find(|entry| entry.mid == mid)
        .unwrap();
    assert_ne!(entry.hash_mid, mid);
    let first: RunRecord = rig
        .runner
        .store
        .snapshot(&reference, |tx| Ok(tx.run_state(run_id)?.unwrap()))
        .unwrap();
    assert_eq!(first.first_reply.as_deref(), Some(entry.hash_mid.as_str()));

    rig.catch_up().await;
    let page = rig
        .call("session.read", json!({"from_ordinal":0,"limit":20}))
        .await;
    let ids = mids(&page);
    assert!(!ids.contains(&entry.hash_mid), "{page}");
    let served = ids.iter().find(|id| id.as_str() == mid).unwrap();

    let publisher = crate::session_events::Publisher::open(
        rig._f.store.clone(),
        &crate::health::Health::default(),
    )
    .unwrap();
    rig.runner.set_step_publisher(publisher.clone());
    rig.runner
        .store
        .write(&reference, |tx| {
            let mut run: RunRecord = tx.run_state(run_id)?.unwrap();
            run.state = "completed".into();
            tx.put_run_state(run_id, &run)?;
            tx.event(json!({"event":"run_ended","run_id":run_id,"state":run.state}));
            Ok(())
        })
        .unwrap();
    let (notice, _) =
        crate::runner::turn_reference_samples::turn_end(&publisher, &rig.binding, &json!(run_id))
            .await;
    let body: Value = serde_json::from_str(&notice.body).unwrap();
    assert_eq!(body["first_reply"], served.as_str(), "{body}");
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
    // The resumed process filled in an answer that nobody gave. Apps don't show it.
    let filler = read["messages"]
        .as_array()
        .unwrap()
        .iter()
        .position(|m| m["message"]["content"][0]["text"] == "No response requested.");
    let mut shown = ids.clone();
    shown.remove(filler.expect("the capture has the filler"));
    assert_eq!(mids(&display), shown, "display rows");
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
            "user",
            "assistant"
        ]
    );
    // A second pass over an unchanged file stores nothing twice.
    rig.catch_up().await;
    assert_eq!(rig.runner.stored_mids(&rig.reference()).unwrap(), ids);
}

#[tokio::test]
async fn claude_gateway_media_step_refusal_ends_with_the_named_limit() {
    use crate::claude_code::gateway::GatewaySessions as _;

    let rig = Rig::new("").await;
    let reference = rig.reference();
    let previous = stand_in::owner().session_ref().unwrap();
    let record = rig.runner.session(&reference).unwrap().unwrap();
    let mut run = rig
        .runner
        .store
        .snapshot(&previous, |tx| tx.live_runs::<RunRecord>())
        .unwrap()
        .pop()
        .unwrap();
    run.run_id = format!("run_{}", uuid::Uuid::new_v4().simple());
    run.lineage = record.lineage;
    run.state = "active".into();
    rig.runner
        .store
        .write(&reference, |tx| tx.put_run(&run.run_id, &run))
        .unwrap();
    let mut subscription = rig
        .runner
        .subscribe(&rig.binding, &json!({}))
        .await
        .unwrap();
    assert!(
        rig.host
            .media_step_refused(&reference, &run.run_id, Some("long_edge_above"))
            .await
    );
    let ended = dispatch(
        &rig.runner,
        &rig.binding,
        "run.status",
        json!({"run_id":run.run_id}),
    )
    .await;
    assert_eq!(ended["state"], "error", "{ended}");
    assert_eq!(
        ended["error"]["provider_code"], "media_limit_exceeded",
        "{ended}"
    );
    assert_eq!(
        ended["error"]["detail"],
        json!({"limit":"long_edge_above","causes":[
            {"code":"too_much_attached","group":"limit","module":"llm-runner","started":"unknown"}
        ]})
    );
    super::media_limits::samples::check(
        &rig.runner,
        &rig.binding,
        &mut subscription,
        &run.run_id,
        ended,
        &[rig._dir.path(), rig._f._dir.path()],
    )
    .await;
}

/// Every media mode reads a Claude Code session, `session.read` with display facts and raw
/// `session.history` alike, and names each entry by the id the host gave it. A Claude Code
/// body names no id, so a `descriptors` read takes each entry's id from the index, as
/// every other mode does.
#[tokio::test]
async fn every_media_mode_reads_each_entry_under_the_id_the_host_gave_it() {
    let rig = Rig::new(SESSION).await;
    rig.catch_up().await;
    let ids: Vec<String> = rig
        .journal_entries()
        .iter()
        .map(|e| e.mid.clone())
        .collect();
    assert_eq!(ids.len(), 13);
    for media in [
        None,
        Some("inline"),
        Some("blocks"),
        Some("descriptors"),
        Some("media_refs"),
    ] {
        let mut read = json!({"from_ordinal": 1, "limit": 50, "include_display_facts": true});
        let mut history = json!({"limit": 50});
        if let Some(media) = media {
            read["media"] = json!(media);
            history["media"] = json!(media);
        }
        let page = rig.call("session.read", read).await;
        assert_eq!(mids(&page), ids, "session.read, media {media:?}");
        let page = rig.call("session.history", history).await;
        assert_eq!(mids(&page), ids, "session.history, media {media:?}");
    }
}

/// While the session file only grows, each pass takes in what follows the entries the
/// host already handed over, reading no index rows at all. A pass over a message Claude
/// Code rewrote walks the runner's stored history back from its newest entry only until
/// the file agrees, a short page of index rows: the runner's whole entry index is never
/// read, since that costs time in proportion to the history's length on every pass of a
/// busy session.
#[tokio::test]
async fn a_growing_history_is_taken_in_without_rereading_the_whole_index() {
    // The read count is kept per session reference, so this test's session gets a name
    // of its own: other rig tests running alongside would add their reads to it.
    let rig = Rig::named("", Some("index-reads-on-growth")).await;
    let first = before_resume();
    let lines: Vec<&str> = first.lines().collect();
    // The file as it stood each time it named one more whole entry, and whether those
    // entries began with the ones before (else Claude Code rewrote one, which only the
    // runner's index can show).
    let probe = rig.file.with_extension("probe");
    let mut cuts = Vec::new();
    let mut named: Vec<(String, String)> = Vec::new();
    let mut rewrites: u64 = 0;
    for end in 1..=lines.len() {
        let text = lines[..end].join("\n") + "\n";
        std::fs::write(&probe, &text).unwrap();
        let mut journal = Journal::new(&probe);
        journal.refresh().unwrap();
        if let Ok(entries) = journal.entries(true) {
            let mids: Vec<_> = entries.into_iter().map(|e| (e.mid, e.body_hash)).collect();
            if mids.len() > named.len() {
                if !mids.starts_with(&named) {
                    rewrites += 1;
                }
                named = mids;
                cuts.push(text);
            }
        }
    }
    assert!(
        cuts.len() as u64 >= rewrites + 3,
        "the file grew {} times, {rewrites} of them rewriting",
        cuts.len()
    );
    for text in &cuts {
        std::fs::write(&rig.file, text).unwrap();
        rig.catch_up().await;
    }
    // Read before the check below, which reads the whole index itself.
    let walked = rig.runner.index_rows_read(&rig.reference());
    let expected: Vec<String> = rig.journal_entries().into_iter().map(|e| e.mid).collect();
    assert_eq!(rig.runner.stored_mids(&rig.reference()).unwrap(), expected);
    // Each rewrite reads at most the walk's first page of eight rows; growth reads none.
    assert!(
        walked <= 8 * rewrites,
        "{walked} index rows read over {} passes, {rewrites} of them over a rewrite",
        cuts.len()
    );
}

/// A session file of `turns` plain turns, each a prompt and a one-block reply, with the
/// request Claude Code sent for each, and the messages in order.
fn plain_turns(turns: usize) -> (String, Vec<Value>) {
    let mut lines = Vec::new();
    let mut messages = Vec::new();
    let mut previous: Option<Value> = None;
    for turn in 1..=turns {
        let user = says("user", &format!("prompt {turn}"));
        lines.push(json!({"type":"user","message":user}).to_string());
        let id = format!("plain-{turn}");
        let base = (turn > 1).then(|| format!("plain-{}", turn - 1));
        let tail: Vec<&Value> = previous.iter().chain([&user]).collect();
        let keep = if turn > 1 { 2 * turn - 3 } else { 0 };
        lines.push(request(&id, base.as_deref(), keep, &tail));
        let answer = says("assistant", &format!("reply {turn}"));
        messages.push(user.clone());
        messages.push(answer.clone());
        let mut row: Value = serde_json::from_str(&facts_row(
            &format!("msg_plain_{turn}"),
            answer["content"].clone(),
            turn as u8,
            "end_turn",
            10,
            2,
        ))
        .unwrap();
        row["requestRef"] = json!(id);
        lines.push(row.to_string());
        previous = Some(answer);
    }
    (lines.join("\n") + "\n", messages)
}

/// A module start knows nothing of what its host handed the runner, so its first pass
/// learns where the session file and the stored history agree. It walks the stored
/// history back from the newest entry, which the unchanged file still holds, so it reads
/// one short page of index rows however long the history is, and changes nothing.
#[tokio::test]
async fn a_module_start_reads_only_the_newest_index_rows_of_a_long_history() {
    let mut rig = Rig::named(&plain_turns(30).0, Some("index-reads-on-start")).await;
    rig.catch_up().await;
    let reference = rig.reference();
    let expected: Vec<String> = rig.journal_entries().into_iter().map(|e| e.mid).collect();
    assert_eq!(expected.len(), 60);
    assert_eq!(rig.runner.stored_mids(&reference).unwrap(), expected);
    let version = rig.history_version().await;
    let before = rig.runner.index_rows_read(&reference);
    rig.restart().await;
    rig.catch_up().await;
    let walked = rig.runner.index_rows_read(&reference) - before;
    assert!(
        walked <= 16,
        "the module start read {walked} of 60 index rows, not one short page"
    );
    assert_eq!(
        rig.history_version().await,
        version,
        "reading the unchanged file again rewrote the history"
    );
    assert_eq!(rig.runner.stored_mids(&reference).unwrap(), expected);
}

/// A resumed process stores the newest reply again with other bytes under its id, as
/// Claude Code does a reply it resumes from. The pass cuts the stored history back to
/// just before that reply and stores it again, reading one short page of index rows on a
/// long history, never the whole index.
#[tokio::test]
async fn a_rewritten_newest_reply_is_found_from_the_end_of_a_long_history() {
    let (text, messages) = plain_turns(30);
    let rig = Rig::named(&text, Some("index-reads-on-rewrite")).await;
    rig.catch_up().await;
    let reference = rig.reference();
    let version = rig.history_version().await;
    let before_reply: Vec<&Value> = messages[..59].iter().collect();
    let rewritten = says("assistant", "reply 30, said otherwise");
    let resumed: Vec<&Value> = before_reply.iter().copied().chain([&rewritten]).collect();
    rig.append(&[
        request("plain-resume", None, 0, &before_reply),
        facts_row(
            "msg_plain_30",
            rewritten["content"].clone(),
            31,
            "end_turn",
            10,
            2,
        ),
        request("plain-31", None, 0, &resumed),
    ]);
    let before = rig.runner.index_rows_read(&reference);
    rig.catch_up().await;
    let walked = rig.runner.index_rows_read(&reference) - before;
    assert!(
        walked <= 8,
        "the pass over the rewrite read {walked} of 60 index rows, not one short page"
    );
    assert_ne!(
        rig.history_version().await,
        version,
        "the rewritten reply wasn't stored again"
    );
    let expected: Vec<String> = rig.journal_entries().into_iter().map(|e| e.mid).collect();
    assert_eq!(rig.runner.stored_mids(&reference).unwrap(), expected);
    let read = rig
        .call("session.read", json!({"from_ordinal": 59, "limit": 5}))
        .await;
    let texts: Vec<&str> = read["messages"][1]["message"]["content"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|block| block["text"].as_str())
        .collect();
    assert_eq!(texts, ["reply 30, said otherwise"], "{read}");
}

/// The host's follower takes in what the session file gained even when another reader of
/// the session read those lines first: the gateway asking which entry each message of a
/// request is, or a read for the session's compaction, refreshes the same journal. The
/// follower's timed pass does the whole pass only when the file grew or the session was
/// marked as changed (by a delivery, a stdout event or a catch-up), so without the journal
/// telling it of lines another reader took in, a run's prompt read that way would wait
/// for one of those.
#[tokio::test]
async fn the_follower_takes_in_lines_another_reader_read_first() {
    let whole = before_resume();
    let lines: Vec<&str> = whole.lines().collect();
    let rig = Rig::new(&(lines[..lines.len() / 2].join("\n") + "\n")).await;
    rig.catch_up().await;
    let reference = rig.reference();
    let before = rig.runner.stored_mids(&reference).unwrap();
    std::fs::write(&rig.file, &whole).unwrap();
    let expected: Vec<String> = rig.journal_entries().into_iter().map(|e| e.mid).collect();
    assert!(expected.len() > before.len(), "the file gained no entry");
    // Another reader refreshes the session's journal before the follower's next pass.
    rig.host.known_messages(&reference, &[]).await.unwrap();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    while rig.runner.stored_mids(&reference).unwrap() != expected {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the follower never took in what another reader read first: {:?}",
            rig.runner.stored_mids(&reference).unwrap()
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

/// The describe a Claude Code session's caller gets passes the contract crate's
/// `check_describe` (each declared group has its operations and dependencies), names
/// `harness.host_start` for starting a head, and declares what a head needs: adoption,
/// plan-named senders with their grants on `session.head`, ordered delivery lists of the
/// two modes Claude Code takes, and plan-named readers. It also declares the read groups
/// served from Claude Code's session file and the MCP gate's call records (finish,
/// display facts, run and session usage, call keys and pins, and `run.tool_calls`), and
/// the send-side groups the shared runner serves (owner and sender retract, sender succession, client
/// message ids, message marks, wake directives, the rich UI stamp, interrupt and its
/// reason, user commands) with their ops, and the live groups: `session.subscribe` with
/// typed live events, and the sender of a module's send on its stored user message. It
/// declares the owner's plan changes (`session_change`) with plan notes, and their ops,
/// and the run limits the module holds itself (`max_steps`, `max_output_tokens`,
/// `no_tools`) with `system_text_default`, stopping everything a session runs
/// (`stop_all`) with its op, photos and files: uploads on sends, sends of files alone and
/// media references on reads, with the upload ops and `session.media_read`, a session's
/// retention with the runner's limits, and the reports of what blocks the gateway's
/// admissions (`admission_reports`).
#[test]
fn the_claude_code_describe_declares_what_a_head_needs() {
    use cortexkit_role_llm_runner::capabilities as groups;
    let value = describe_claude_code();
    cortexkit_role_llm_runner::describe::check_describe(&value)
        .expect("the describe fails the consumer check");
    let decoded: cortexkit_role_llm_runner::describe::RoleDescribe =
        serde_json::from_value(value.clone()).unwrap();
    for group in [
        groups::ADOPT,
        groups::HEAD_SENDER,
        groups::DELIVERY_ORDER,
        groups::TEMPLATE_DATETIME,
        groups::APP_READERS,
        groups::STEER,
        groups::QUEUE,
        groups::FINISH_REASON,
        groups::STEP_EVENTS,
        groups::READ_DISPLAY_FACTS,
        groups::RUN_USAGE,
        groups::SESSION_USAGE,
        groups::CALL_IDENTITY,
        groups::RUN_TOOL_CALLS,
        groups::RETRACT,
        groups::RETRACT_OWN_SEND,
        groups::SENDER_SUCCESSION,
        groups::CLIENT_MESSAGE_ID,
        groups::MESSAGE_MARKS,
        groups::NOTICE_WITH_SPEAKS_FOR,
        groups::NOTICE_KEEP,
        groups::TAG_READ,
        groups::TAG_READ_HISTORY,
        groups::TURN_DIRECTIVES,
        groups::RICH_UI_STAMP,
        groups::INTERRUPT,
        groups::INTERRUPT_REASON,
        groups::USER_COMMANDS,
        groups::STREAMING,
        groups::LIVE_EVENTS,
        groups::MESSAGE_SENDERS,
        groups::SESSION_CHANGE,
        groups::PLAN_NOTES,
        groups::NOTICES,
        groups::HEAD_SELECTION,
        groups::MAX_STEPS,
        groups::MAX_OUTPUT_TOKENS,
        groups::NO_TOOLS,
        groups::SYSTEM_TEXT_DEFAULT,
        groups::STOP_ALL,
        groups::SEND_PROMOTE,
        groups::ATTACHMENTS,
        groups::MEDIA_ONLY_SEND,
        groups::MEDIA_REFS,
        groups::RETENTION,
        // The gateway's admissions are the runner's own, and it reports what blocks them.
        groups::ADMISSION_REPORTS,
    ] {
        assert!(decoded.declares(group), "{group}");
    }
    assert_eq!(
        value["retention"],
        json!({"max_seconds": RETENTION_MAX_SECONDS, "delete_within_ms": RETENTION_DELETE_WITHIN_MS})
    );
    assert_eq!(
        decoded.delivery_order_modes,
        Some(vec![
            "tool_result".into(),
            "turn_system".into(),
            "steer".into(),
            "idle_start".into()
        ])
    );
    assert_eq!(value["extensions"], json!([HOST_START_EXTENSION]));
    for op in [
        ops::SESSION_ADOPT,
        ops::RUN_TOOL_CALLS,
        ops::SESSION_RETRACT,
        ops::SESSION_USER_COMMAND,
        ops::SESSION_USER_COMMAND_STATUS,
        ops::SESSION_SUBSCRIBE,
        ops::SESSION_REFRESH,
        ops::SESSION_REFRESH_POLICY,
        ops::SESSION_FLUSH_PREFIX,
        ops::SESSION_STOP_ALL,
        ops::SESSION_PROMOTE,
        ops::SESSION_UPLOAD_BEGIN,
        ops::SESSION_UPLOAD_APPEND,
        ops::SESSION_UPLOAD_STATUS,
        ops::SESSION_UPLOAD_COMMIT,
        ops::SESSION_MEDIA_READ,
    ] {
        assert!(OPS_CLAUDE_CODE.contains(&op), "{op}");
    }
}

/// After an interrupt Claude Code merges the stopped prompt with the record of the
/// interruption into one message. The entries before it keep their ids and numbers on
/// the same history line, whose history version rises; the merged message and what
/// follows replace the newer entries in place.
#[tokio::test]
async fn a_rewritten_newest_message_keeps_what_came_before() {
    let rig = Rig::new(&before_resume()).await;
    rig.catch_up().await;
    let first = rig.runner.stored_mids(&rig.reference()).unwrap();
    assert_eq!(first.len(), 10, "the interrupted request's messages");
    let head = rig.call("session.head", json!({})).await;
    let lineage = rig
        .runner
        .session(&rig.reference())
        .unwrap()
        .unwrap()
        .lineage;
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
    assert_eq!(
        rig.runner
            .session(&rig.reference())
            .unwrap()
            .unwrap()
            .lineage,
        lineage
    );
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

/// A journal line holding `message` under its hash, as Claude Code writes a message no
/// conversation row holds (`claude_code::journal`).
fn blob(message: &Value) -> String {
    let hash = crate::claude_code::journal::message_hash(message);
    json!({"type": "api-request-blob", "hash": hash, "message": message}).to_string()
}

/// A journal line for model request `id`: the first `keep` messages of request `base`,
/// then `tail`.
fn request(id: &str, base: Option<&str>, keep: usize, tail: &[&Value]) -> String {
    let tail: Vec<String> = tail
        .iter()
        .map(|message| crate::claude_code::journal::message_hash(message))
        .collect();
    json!({"type": "api-request", "id": id, "base": base, "keep": keep, "tail": tail}).to_string()
}

fn says(role: &str, text: &str) -> Value {
    json!({"role": role, "content": [{"type": "text", "text": text}]})
}

#[tokio::test]
async fn claude_intake_ignores_runner_only_answers_when_comparing_the_journal() {
    let first = says("user", "first prompt");
    let mut rig = Rig::new(&format!(
        "{}\n{}\n",
        blob(&first),
        request("first", None, 0, &[&first])
    ))
    .await;
    rig.catch_up().await;
    let reference = rig.reference();
    let session = rig.runner.session(&reference).unwrap().unwrap();
    let mid = "thalamus-final-test";
    let marker = super::request_rides::RUNNER_ENTRY_KEY;
    let empty = json!({"role":"assistant", "content":[], marker: true});
    let codec = store::entry_codec::for_session(&session).unwrap();
    let decoded = store::entry_codec::decode_with_id(codec, &empty, mid);
    let input = store::window::WindowInput {
        entry: store::transcript::NewEntry {
            raw: &empty.to_string(),
            written_at: 1,
            run_id: None,
            delivered_as: None,
            tag_rendered: false,
        },
        tags: &[],
    };
    rig.runner
        .store
        .write(&reference, |tx| {
            tx.ingest_decoded_window(&session, &[input], &[decoded], None)
        })
        .unwrap();

    let second = says("user", "second prompt");
    rig.append(&[
        blob(&second),
        request("extend", Some("first"), 1, &[&second]),
    ]);
    // The restarted intake has to compare the file against the whole stored index.
    rig.restart().await;
    rig.catch_up().await;
    assert_eq!(
        rig.history_version().await,
        session.history_version,
        "an append after a runner-only answer is not a history rewrite"
    );
    let read = rig
        .call("session.read", json!({"from_ordinal": 1, "limit": 10}))
        .await;
    assert_eq!(read["messages"][1]["mid"], mid, "{read}");
    assert_eq!(
        read["messages"][2]["message"]["content"], "second prompt",
        "{read}"
    );

    let changed = says("user", "rewritten second prompt");
    rig.append(&[
        blob(&changed),
        request("rewrite", Some("first"), 1, &[&changed]),
    ]);
    rig.catch_up().await;
    assert_eq!(rig.history_version().await, session.history_version + 1);
    let rewritten = rig
        .call("session.read", json!({"from_ordinal": 1, "limit": 10}))
        .await;
    assert_eq!(rewritten["messages"][1], read["messages"][1], "{rewritten}");
    assert_eq!(
        rewritten["messages"][2]["message"]["content"], "rewritten second prompt",
        "{rewritten}"
    );
}

/// An index row standing for the entry `mid` stored under `digest`, for the comparison of
/// stored entries with the session file's.
fn indexed_as(mid: &str, digest: String) -> store::entries::Entry {
    store::entries::Entry {
        ordinal: 0,
        mid: mid.into(),
        raw: String::new(),
        written_at: 0,
        role: String::new(),
        parent_mid: None,
        origin: "host".into(),
        host_semantic_digest: String::new(),
        entry_digest: digest,
        run_id: None,
        delivered_as: None,
        anchor_mid: None,
        tag_rendered: false,
    }
}

/// The digest intake stores `message` under: that of its served form, by the session's rule for
/// replies.
fn intake_digest(message: &Value, cleaning: Cleaning) -> String {
    store::harness_content::entry_digest(
        &store::harness_content::served_message(
            crate::compaction::ANTHROPIC_SERIALIZER_PROFILE,
            cleaning,
            message,
        )
        .unwrap(),
    )
}

/// A reply that echoed a tag number is stored under the digest of its cleaned form, while
/// the session file keeps the bytes the model wrote. The comparison a pass makes of the
/// runner's entries with the file's finds such a reply unchanged, as it does a reply
/// stored before the session began cleaning replies; a reply with other words is changed.
#[test]
fn the_comparison_finds_a_cleaned_reply_unchanged_and_a_rewritten_one_changed() {
    use crate::claude_code::host::same_body;
    let reply = says("assistant", "§3§ Hello back.");
    // Cleaning changes this reply, so its stored digest isn't that of the file's bytes.
    assert_ne!(
        intake_digest(&reply, Cleaning::EverySign),
        intake_digest(&reply, Cleaning::AsWritten)
    );
    let cleaned = indexed_as("r", intake_digest(&reply, Cleaning::EverySign));
    assert!(same_body(
        &cleaned,
        &reply,
        crate::neutral::reply_text::Replies::cleaned(None)
    ));
    // A reply stored before the session served replies cleaned kept its raw form's digest.
    let before_cleaning = indexed_as("r", intake_digest(&reply, Cleaning::AsWritten));
    assert!(same_body(
        &before_cleaning,
        &reply,
        crate::neutral::reply_text::Replies::cleaned(None)
    ));
    // A session that doesn't clean its replies stores and compares the raw form.
    assert!(same_body(
        &before_cleaning,
        &reply,
        crate::neutral::reply_text::Replies::AS_WRITTEN
    ));
    // Claude Code rewrote the reply under the same id.
    assert!(!same_body(
        &cleaned,
        &says("assistant", "§3§ Other words."),
        crate::neutral::reply_text::Replies::cleaned(None)
    ));
}

/// A tool-using turn whose replies echo the tag numbers the model was shown, in a session
/// that serves its replies cleaned of them. A module start walks the runner's stored
/// history back against the unchanged file and changes nothing: no entry is stored again and the
/// history version stays. A later turn that only extends the file doesn't rewrite either.
/// When Claude Code then really rewrites the newest reply, the history is cut back to
/// exactly the entries before it, the cleaned reply among them.
#[tokio::test]
async fn an_unchanged_file_with_cleaned_replies_is_read_again_without_a_rewrite() {
    let user = says("user", "call echo please");
    let call = json!({"type":"tool_use","id":"toolu_tagged","name":"echo","input":{"text":"hi"}});
    let calling =
        json!({"role":"assistant","content":[{"type":"text","text":"§3§ Calling echo."}, call]});
    let result = json!({"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_tagged","content":"echo: hi"}]});
    let answer = says("assistant", "§5§ Echo said hi.");
    let answered = |mid: &str, message: &Value, second: u8, stop: &str, request: &str| {
        let mut row: Value = serde_json::from_str(&facts_row(
            mid,
            message["content"].clone(),
            second,
            stop,
            10,
            2,
        ))
        .unwrap();
        row["requestRef"] = json!(request);
        row.to_string()
    };
    let text = [
        json!({"type":"user","message":user}).to_string(),
        request("tagged-1", None, 0, &[&user]),
        answered("msg_tagged_call", &calling, 1, "tool_use", "tagged-1"),
        json!({"type":"user","timestamp":"2026-01-01T00:00:02.000Z","message":result}).to_string(),
        request("tagged-2", Some("tagged-1"), 1, &[&calling, &result]),
        answered("msg_tagged_final", &answer, 3, "end_turn", "tagged-2"),
    ]
    .join("\n")
        + "\n";
    let mut rig = Rig::new(&text).await;
    let reference = rig.reference();
    // The session's requests render tag numbers, so its replies are served cleaned.
    let mut session = rig.runner.session(&reference).unwrap().unwrap();
    session.render_tags = true;
    rig.runner
        .store
        .write(&reference, |tx| tx.put_session(&session, 1_000_000))
        .unwrap();
    assert!(rig
        .runner
        .session(&reference)
        .unwrap()
        .unwrap()
        .replies()
        .is_cleaned());
    rig.catch_up().await;
    rig.holds_the_journal("the first pass").await;
    let index = |rig: &Rig| rig.runner.stored_entry_index(&rig.reference()).unwrap();
    let first = index(&rig);
    assert_eq!(first.len(), 4, "{first:?}");
    // The replies are served cleaned, so their stored digests aren't those of the file's
    // bytes: the case the comparison must get right.
    let read = rig
        .call("session.read", json!({"from_ordinal": 1, "limit": 50}))
        .await;
    assert_eq!(
        read["messages"][1]["message"]["content"][0]["text"],
        "Calling echo."
    );
    assert_eq!(
        read["messages"][3]["message"]["content"][0]["text"],
        "Echo said hi."
    );
    assert_eq!(
        first[1].entry_digest,
        intake_digest(&calling, Cleaning::EverySign)
    );
    let version = rig.history_version().await;

    // A module start: the new host knows nothing of what was handed over, so it walks the
    // runner's stored history back against the file, which hasn't changed.
    rig.restart().await;
    rig.catch_up().await;
    assert_eq!(
        rig.history_version().await,
        version,
        "reading the unchanged file again rewrote the history"
    );
    assert_eq!(
        index(&rig),
        first,
        "reading the unchanged file again stored entries again"
    );
    // And again: the read is no correction that settles after one go.
    rig.restart().await;
    rig.catch_up().await;
    assert_eq!(rig.history_version().await, version);
    assert_eq!(index(&rig), first);

    // A turn that only extends the file.
    let next = says("user", "once more");
    let more = says("assistant", "§7§ Once more said.");
    rig.append(&[
        json!({"type":"user","message":next}).to_string(),
        request("tagged-3", Some("tagged-2"), 3, &[&answer, &next]),
        answered("msg_tagged_more", &more, 5, "end_turn", "tagged-3"),
    ]);
    rig.catch_up().await;
    rig.holds_the_journal("after a turn that extends").await;
    assert_eq!(
        rig.history_version().await,
        version,
        "a turn that only extends rewrote"
    );
    let extended = index(&rig);
    assert_eq!(extended[..first.len()], first[..]);
    assert_eq!(extended.len(), 6, "{extended:?}");

    // A resumed process stores the newest reply again with other bytes under its id, as
    // Claude Code does a reply it resumes from, and its next request carries those: the
    // history keeps exactly the five entries before it, the cleaned replies among them,
    // and stores the new reply.
    let rewritten = says("assistant", "§7§ Said otherwise.");
    // Intake refuses a parked session (`host_parked`), so the rewrite below is stored only
    // if the session isn't parked: make sure of that, as a send that wakes a parked
    // session would. The restarts themselves don't park it.
    let mut session = rig.runner.session(&reference).unwrap().unwrap();
    session.parked = false;
    rig.runner
        .store
        .write(&reference, |tx| tx.put_session(&session, 1_000_000))
        .unwrap();
    let before = [&user, &calling, &result, &answer, &next];
    rig.append(&[
        request("tagged-resume", None, 0, &before),
        facts_row(
            "msg_tagged_more",
            rewritten["content"].clone(),
            6,
            "end_turn",
            10,
            2,
        ),
        request("tagged-4", None, 0, &[&before[..], &[&rewritten]].concat()),
    ]);
    rig.catch_up().await;
    rig.holds_the_journal("after the rewrite").await;
    assert_eq!(rig.history_version().await, version + 1);
    let changed_from: u64 = rig
        ._f
        .store
        .with_conn(|conn| {
            conn.query_row(
                "SELECT MIN(changed_from) FROM harness_runner_history_rewrite WHERE session_ref=?1 AND history_version>?2",
                rusqlite::params![reference, sql_i64(version)?],
                |r| read_u64(r, 0),
            )
        })
        .unwrap();
    assert_eq!(changed_from, 6, "the rewrite starts at the rewritten reply");
    let after = index(&rig);
    assert_eq!(
        after[..5],
        extended[..5],
        "the entries before the rewrite are kept"
    );
    assert_eq!(after.len(), 6, "{after:?}");
    assert_eq!(after[5].mid, "msg_tagged_more");
    assert_eq!(
        after[5].entry_digest,
        intake_digest(&rewritten, Cleaning::EverySign)
    );
    let read = rig
        .call("session.read", json!({"from_ordinal": 6, "limit": 5}))
        .await;
    assert_eq!(
        read["messages"][0]["message"]["content"][0]["text"],
        "Said otherwise."
    );
    // And reading the rewritten file again changes nothing more.
    rig.restart().await;
    rig.catch_up().await;
    assert_eq!(rig.history_version().await, version + 1);
    assert_eq!(index(&rig), after);
}

impl Rig {
    /// Add `lines` to the session file, as Claude Code appends to it.
    fn append(&self, lines: &[String]) {
        use std::io::Write;
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&self.file)
            .unwrap();
        for line in lines {
            writeln!(file, "{line}").unwrap();
        }
    }

    /// Index `messages` under the numbers given, as a lifetime index keeps the numbers of
    /// entries a move to a new line removed when nothing forgets them.
    fn left_behind(&self, messages: &[(&Value, u64)]) {
        self._f
            .store
            .with_conn(|conn| {
                for (message, ordinal) in messages {
                    conn.execute(
                        "INSERT INTO harness_runner_message_index(session_ref,mid,ordinal,written_at) VALUES (?1,?2,?3,1)",
                        rusqlite::params![
                            self.reference(),
                            crate::claude_code::journal::message_hash(message),
                            sql_i64(*ordinal)?
                        ],
                    )?;
                }
                Ok(())
            })
            .unwrap();
    }

    async fn history_version(&self) -> u64 {
        let head = self.call("session.head", json!({})).await;
        head["history_version"]
            .as_u64()
            .unwrap_or_else(|| panic!("{head}"))
    }

    /// The runner's entries match the journal's, in order, numbered from 1 up, and the
    /// lifetime index gives each message the number its entry has.
    async fn holds_the_journal(&self, when: &str) {
        let expected: Vec<String> = self.journal_entries().into_iter().map(|e| e.mid).collect();
        assert_eq!(
            self.runner.stored_mids(&self.reference()).unwrap(),
            expected,
            "{when}"
        );
        let read = self
            .call("session.read", json!({"from_ordinal": 1, "limit": 50}))
            .await;
        assert_eq!(mids(&read), expected, "{when}: session.read");
        let history = self.call("session.history", json!({"limit": 50})).await;
        assert_eq!(mids(&history), expected, "{when}: session.history");
        for (at, entry) in read["messages"].as_array().unwrap().iter().enumerate() {
            let mid = entry["mid"].as_str().unwrap();
            assert_eq!(entry["ordinal"], at as u64 + 1, "{when}: {mid}");
            let indexed = self
                .runner
                .store
                .snapshot(&self.reference(), |tx| tx.message_assignment(mid))
                .unwrap()
                .map(|assigned| assigned.ordinal);
            assert_eq!(indexed, Some(at as u64 + 1), "{when}: {mid}'s index row");
        }
    }
}

/// A turn that ends on an error (a provider's 429) is dropped by Claude Code: its next
/// request starts again from nothing, with the new prompt and the same reminder (a
/// `system` message) it sends with every request. The reminder's id is its content hash,
/// so each such request sends it under the id the runner gave it on the line it just left.
/// It is stored again on the new line each time, numbered after the new prompt, and the
/// turns that extend the line then take their messages in without a rewrite.
#[tokio::test]
async fn a_message_resent_after_a_dropped_turn_is_stored_on_the_new_line() {
    let rig = Rig::new("").await;
    let reminder = says("system", "The deferred tools you can load.");
    let mut version = None;
    for (at, prompt) in ["first try", "second try", "third try"]
        .into_iter()
        .enumerate()
    {
        let prompt = says("user", prompt);
        let mut lines = vec![blob(&prompt)];
        if at == 0 {
            lines.push(blob(&reminder));
        }
        lines.push(request(&format!("r{at}"), None, 0, &[&prompt, &reminder]));
        rig.append(&lines);
        rig.catch_up().await;
        rig.holds_the_journal(&format!("request {at}")).await;
        let now = rig.history_version().await;
        if let Some(before) = version {
            assert_eq!(now, before + 1, "request {at} dropped the turn before it");
        }
        version = Some(now);
    }
    let version = version.unwrap();
    // Two turns extend the third request's line.
    let (answer, next) = (says("assistant", "An answer."), says("user", "And then?"));
    rig.append(&[
        blob(&answer),
        blob(&next),
        request("r3", Some("r2"), 2, &[&answer, &next]),
    ]);
    rig.catch_up().await;
    rig.holds_the_journal("the first turn after").await;
    let (answer, next) = (says("assistant", "Another."), says("user", "Last one."));
    rig.append(&[
        blob(&answer),
        blob(&next),
        request("r4", Some("r3"), 4, &[&answer, &next]),
    ]);
    rig.catch_up().await;
    rig.holds_the_journal("the second turn after").await;
    assert_eq!(rig.runner.stored_mids(&rig.reference()).unwrap().len(), 6);
    assert_eq!(
        rig.history_version().await,
        version,
        "turns that only extend the line rewrite nothing"
    );
}

/// A session whose history line is missing a message the journal holds: a dropped turn
/// left the message's number behind in the lifetime index, so intake that takes any
/// indexed message for a stored one never stored it on the line again, and every turn
/// since rewrote the line from that message on, storing only the messages the index had
/// never seen. Its next pass rewrites the line once, which forgets every number left
/// behind (one of a message the journal no longer names among them), and stores every
/// message the journal holds. The turn after that only extends the line.
#[tokio::test]
async fn a_line_missing_a_resent_message_is_rebuilt_whole_at_the_next_pass() {
    let rig = Rig::new("").await;
    let first = says("user", "third try");
    let reminder = says("system", "The deferred tools you can load.");
    let (answer, prompt) = (says("assistant", "An answer."), says("user", "And then?"));
    let (newest, next) = (says("assistant", "Another."), says("user", "Last one."));
    let gone = says("user", "first try");
    // The line as it was left: the first message, then only the newest turn.
    rig.append(&[
        blob(&first),
        blob(&newest),
        blob(&next),
        request("r0", None, 0, &[&first, &newest, &next]),
    ]);
    rig.catch_up().await;
    // The numbers the index kept for messages it skipped, which entries of the line now
    // hold: the reminder and the answer were both entry 2 on lines left behind.
    rig.left_behind(&[(&reminder, 2), (&answer, 2), (&prompt, 3), (&gone, 4)]);
    let version = rig.history_version().await;
    // The journal's newest request: every message, the newest turn last.
    rig.append(&[
        blob(&reminder),
        blob(&answer),
        blob(&prompt),
        request(
            "r1",
            None,
            0,
            &[&first, &reminder, &answer, &prompt, &newest, &next],
        ),
    ]);
    rig.catch_up().await;
    rig.holds_the_journal("the next pass").await;
    assert_eq!(rig.runner.stored_mids(&rig.reference()).unwrap().len(), 6);
    assert_eq!(rig.history_version().await, version + 1, "one rewrite");
    let gone = crate::claude_code::journal::message_hash(&gone);
    assert!(
        !rig.runner.message_stored(&rig.reference(), &gone).unwrap(),
        "the rewrite forgot the number a line left behind"
    );
    let (reply, last) = (says("assistant", "Done."), says("user", "Thanks."));
    rig.append(&[
        blob(&reply),
        blob(&last),
        request("r2", Some("r1"), 6, &[&reply, &last]),
    ]);
    rig.catch_up().await;
    rig.holds_the_journal("the turn after").await;
    assert_eq!(
        rig.history_version().await,
        version + 1,
        "the turn after only extends the line"
    );
}

/// The same broken state where the next pass needs no rewrite: the line holds the first
/// message the journal names, and the message after it has a number a line left behind.
/// Intake stores it as the line's next entry, and the history version stays.
#[tokio::test]
async fn a_message_whose_number_a_line_left_behind_is_stored_when_the_line_reaches_it() {
    let rig = Rig::new("").await;
    let first = says("user", "third try");
    let reminder = says("system", "The deferred tools you can load.");
    let answer = says("assistant", "An answer.");
    rig.append(&[blob(&first), request("r0", None, 0, &[&first])]);
    rig.catch_up().await;
    rig.left_behind(&[(&reminder, 2)]);
    let version = rig.history_version().await;
    rig.append(&[
        blob(&reminder),
        blob(&answer),
        request("r1", Some("r0"), 1, &[&reminder, &answer]),
    ]);
    rig.catch_up().await;
    rig.holds_the_journal("the next pass").await;
    assert_eq!(rig.runner.stored_mids(&rig.reference()).unwrap().len(), 3);
    assert_eq!(rig.history_version().await, version, "no rewrite");
}

/// A host whose stored messages don't say how a step ended, and which reports the end
/// of each turn itself: the test lands each delivery it was handed and says when the
/// turns end, for every run (`ended`) or for the run whose newest prompt is a given
/// message (`by_prompt`), and whether the host is busy. With `local` set it answers from
/// memory (`Host::turn_endings_local`), as OpenCode 2 does, else as a host whose answer
/// needs I/O; each time it is asked, it notes which way and whether the session's lock
/// was held then (`asked_how`, once `watching` names the runner and the session).
struct ReportingHost {
    ledger: crate::management::SharedLedger,
    handed: std::sync::Mutex<Vec<thalamus_harness::contract::DeliveryId>>,
    ended: std::sync::Mutex<Option<host::TurnEnding>>,
    by_prompt: std::sync::Mutex<BTreeMap<String, host::TurnEnding>>,
    busy: std::sync::atomic::AtomicBool,
    asked: std::sync::Mutex<Vec<Vec<thalamus_harness::contract::DeliveryId>>>,
    local: std::sync::atomic::AtomicBool,
    watching: std::sync::OnceLock<(std::sync::Weak<Runner>, String)>,
    /// `(asked locally, the session's lock was held)`, one per question.
    asked_how: std::sync::Mutex<Vec<(bool, bool)>>,
    /// While set, a prompt is accepted but not taken, as by a host not ready to run it.
    accept_only: std::sync::atomic::AtomicBool,
    /// While set, the host says it refused each prompt it was handed, with this error,
    /// once it is idle (`Host::refused_delivery`).
    refusal: std::sync::Mutex<Option<Value>>,
    /// While set, the host says the turn that took each handed prompt ended this way
    /// without a model request carrying it (`Host::ended_unsent`).
    unsent: std::sync::Mutex<Option<host::TurnEnding>>,
    /// Proof for a specific refused delivery, which the host never stored.
    refused_unsent: std::sync::Mutex<
        Option<(
            thalamus_harness::contract::DeliveryId,
            cortexkit_role_llm_runner::run::RunError,
        )>,
    >,
    /// While set, a run the host stopped at its start for want of the plan's tools has its
    /// send delivered again (`Host::redelivers_aborted_start`), as Claude Code's host does.
    redelivers: std::sync::atomic::AtomicBool,
    /// How many times the runner asked the host to stop the running turn.
    interrupts: std::sync::atomic::AtomicUsize,
    /// While set, the host says the turn ended interrupted as soon as it is asked to stop
    /// it, as Claude Code's `result` follows its interrupt.
    ends_on_interrupt: std::sync::atomic::AtomicBool,
    /// While set, the host installs a plan's tools itself, as Claude Code's host does
    /// (`Host::reinstalls_in_place`), so a session started on a plan has its tools from
    /// admission's fetch.
    in_place: std::sync::atomic::AtomicBool,
}

impl ReportingHost {
    fn new(ledger: crate::management::SharedLedger) -> Self {
        Self {
            ledger,
            handed: std::sync::Mutex::new(Vec::new()),
            ended: std::sync::Mutex::new(None),
            by_prompt: std::sync::Mutex::new(BTreeMap::new()),
            busy: std::sync::atomic::AtomicBool::new(false),
            asked: std::sync::Mutex::new(Vec::new()),
            local: std::sync::atomic::AtomicBool::new(false),
            watching: std::sync::OnceLock::new(),
            asked_how: std::sync::Mutex::new(Vec::new()),
            accept_only: std::sync::atomic::AtomicBool::new(false),
            refusal: std::sync::Mutex::new(None),
            unsent: std::sync::Mutex::new(None),
            refused_unsent: std::sync::Mutex::new(None),
            redelivers: std::sync::atomic::AtomicBool::new(false),
            interrupts: std::sync::atomic::AtomicUsize::new(0),
            ends_on_interrupt: std::sync::atomic::AtomicBool::new(false),
            in_place: std::sync::atomic::AtomicBool::new(false),
        }
    }

    /// The answer to a question about the run whose deliveries are `deliveries` and whose
    /// newest prompt is `latest_user`, noting how it was asked.
    fn answer(
        &self,
        local: bool,
        deliveries: &[thalamus_harness::contract::DeliveryId],
        latest_user: Option<&str>,
    ) -> Option<host::TurnEnding> {
        if let Some((runner, reference)) = self.watching.get() {
            if let Some(runner) = runner.upgrade() {
                let held = runner.try_lock(reference).is_none();
                self.asked_how.lock().unwrap().push((local, held));
            }
        }
        self.asked.lock().unwrap().push(deliveries.to_vec());
        let reported = latest_user.and_then(|mid| self.by_prompt.lock().unwrap().get(mid).cloned());
        reported.or_else(|| self.ended.lock().unwrap().clone())
    }
}

#[async_trait::async_trait]
impl host::Host for ReportingHost {
    fn starts_sessions(&self) -> bool {
        true
    }
    fn steer_handoff(&self) -> host::SteerHandoff {
        host::SteerHandoff::Delivered
    }
    fn landing_proves_step(&self) -> bool {
        true
    }
    fn reports_turn_endings(&self) -> bool {
        true
    }
    fn runner_holds_queued_sends(&self) -> bool {
        true
    }
    fn redelivers_aborted_start(&self) -> bool {
        self.redelivers.load(std::sync::atomic::Ordering::SeqCst)
    }
    fn reinstalls_in_place(&self) -> bool {
        self.in_place.load(std::sync::atomic::Ordering::SeqCst)
    }
    /// The harness this host stands for takes a run's model (`head_selection`), so the
    /// model a send names is one it can select, as Claude Code's host answers for a full
    /// model id.
    async fn model_route(
        &self,
        _model: &crate::management::OpenModel,
        _directory: &str,
    ) -> Result<Option<String>, host::ModelsUnknown> {
        Ok(Some("anthropic.messages".into()))
    }
    fn turn_endings_local(&self) -> bool {
        self.local.load(std::sync::atomic::Ordering::SeqCst)
    }
    fn local_turn_ending(
        &self,
        _key: &str,
        _session: &SessionId,
        deliveries: &[thalamus_harness::contract::DeliveryId],
        latest_user: Option<&str>,
    ) -> Option<host::TurnEnding> {
        self.answer(true, deliveries, latest_user)
    }
    async fn turn_ending(
        &self,
        _key: &str,
        _session: &SessionId,
        deliveries: &[thalamus_harness::contract::DeliveryId],
        latest_user: Option<&str>,
    ) -> Option<host::TurnEnding> {
        self.answer(false, deliveries, latest_user)
    }
    async fn launch(
        &self,
        _key: &str,
        launch: &host::Launch,
        _stamp: Option<&subc_protocol::scope::ScopeStamp>,
    ) -> Result<host::Launched, Value> {
        use thalamus_harness::contract::*;
        let id = SessionId(launch.open_id.to_string());
        Ok(host::Launched {
            session: SessionHandle {
                native_id: NativeSessionId(id.0.clone()),
                id,
                host: HostHandle {
                    id: HostId("reporting".into()),
                    harness: HarnessIdentity::ClaudeCode,
                },
            },
            registrations: Vec::new(),
            model: launch.model.clone(),
            content: None,
            created: true,
            private_host_paths: None,
            commit: Default::default(),
        })
    }
    async fn deliver(
        &self,
        _key: &str,
        request: thalamus_harness::ledger::DeliveryRequest,
    ) -> Result<thalamus_harness::ledger::Receipt, thalamus_harness::contract::DeliverError> {
        use thalamus_harness::ledger::ReceiptState;
        let mut ledger = self.ledger.lock().unwrap();
        let id = request.delivery_id.clone();
        let accepted = ledger.accept(request, crate::now()).unwrap();
        if self.accept_only.load(std::sync::atomic::Ordering::SeqCst) {
            return Ok(accepted.receipt);
        }
        if self.refusal.lock().unwrap().is_some() {
            // A host names the prompt it refused by the message id it gave it.
            ledger
                .bind_host_metadata(
                    &id,
                    thalamus_harness::ledger::HostDeliveryMetadata {
                        encoding: "test".into(),
                        message_id: thalamus_harness::contract::MessageId(format!(
                            "refused-{}",
                            id.0
                        )),
                        part_id: String::new(),
                    },
                )
                .unwrap();
        }
        self.handed.lock().unwrap().push(id.clone());
        Ok(ledger
            .transition(&id, ReceiptState::HandedToHost, crate::now())
            .unwrap())
    }
    async fn prepare_ids(
        &self,
        _key: &str,
        request: thalamus_harness::ledger::DeliveryRequest,
    ) -> Result<thalamus_harness::ledger::Receipt, thalamus_harness::contract::DeliverError> {
        Ok(self
            .ledger
            .lock()
            .unwrap()
            .accept(request, crate::now())
            .unwrap()
            .receipt)
    }
    async fn interrupt(
        &self,
        _key: &str,
        _session: &SessionId,
    ) -> Result<(), thalamus_harness::contract::InterruptError> {
        self.interrupts
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if self
            .ends_on_interrupt
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            *self.ended.lock().unwrap() = Some(host::TurnEnding::Interrupted);
        }
        Ok(())
    }
    async fn message(
        &self,
        _key: &str,
        _session: &SessionId,
        _mid: &str,
    ) -> Result<Option<Box<serde_json::value::RawValue>>, thalamus_harness::read_surface::ReadError>
    {
        Ok(None)
    }
    async fn newest(
        &self,
        _key: &str,
        _session: &SessionId,
    ) -> Result<Vec<Box<serde_json::value::RawValue>>, thalamus_harness::read_surface::ReadError>
    {
        Ok(Vec::new())
    }
    async fn state(
        &self,
        _key: &str,
        _session: &SessionId,
    ) -> Result<
        (
            host::HostState,
            Option<thalamus_harness::read_surface::Usage>,
        ),
        thalamus_harness::read_surface::ReadError,
    > {
        let busy = self.busy.load(std::sync::atomic::Ordering::SeqCst);
        Ok((
            if busy {
                host::HostState::Busy
            } else {
                host::HostState::Idle
            },
            None,
        ))
    }
    async fn delete(&self, _key: &str, _session: &SessionId) -> bool {
        true
    }
    async fn refused_delivery(
        &self,
        _key: &str,
        _session: &SessionId,
        _message: &str,
        _since_ms: u64,
    ) -> Option<Value> {
        self.refusal.lock().unwrap().clone()
    }
    async fn ended_unsent(
        &self,
        _key: &str,
        _session: &SessionId,
        _delivery: &thalamus_harness::contract::DeliveryId,
        _text: &str,
    ) -> Option<host::TurnEnding> {
        self.unsent.lock().unwrap().clone()
    }
    fn refused_unsent(
        &self,
        _key: &str,
        _session: &SessionId,
        delivery: &thalamus_harness::contract::DeliveryId,
    ) -> Option<cortexkit_role_llm_runner::run::RunError> {
        self.refused_unsent
            .lock()
            .unwrap()
            .as_ref()
            .filter(|(id, _)| id == delivery)
            .map(|(_, error)| error.clone())
    }
    async fn stop(&self, _key: &str, _session: &SessionId) -> Result<(), crate::Error> {
        Ok(())
    }
}

/// A run on a host that reports its turns' endings ends as the host says its turn ended,
/// asked with the delivery its send handed over, though by then the send is delivered
/// and no longer among the session's live sends. Until the host reports an end, the run
/// stays active.
#[tokio::test]
async fn a_run_ends_as_the_host_reports_its_turn_ended() {
    let dir = tempfile::tempdir().unwrap();
    let (store, ledger) = crate::tests::open(&dir.path().join("store.db"));
    let reporting = Arc::new(ReportingHost::new(ledger.clone()));
    let runner = Runner::with_hosts(
        store.clone(),
        crate::high_water::test_handle(&store),
        ledger.clone(),
        BTreeMap::from([(
            crate::runner::host::CLAUDE_CODE.into(),
            reporting.clone() as Arc<dyn host::Host>,
        )]),
        None,
    )
    .unwrap();
    let project = dir.path().join("project");
    std::fs::create_dir_all(&project).unwrap();
    let mut binding = stand_in::owner();
    binding.identity =
        subc_protocol::BindIdentity::new(crate::runner::host::CLAUDE_CODE, "reporting-session");
    binding.set_folder(&project);
    let call = |method: &'static str, params: Value| {
        let runner = runner.clone();
        let binding = binding.clone();
        async move {
            let body = serde_json::to_vec(&json!({"method": method, "params": params})).unwrap();
            let reply = runner
                .dispatch(&binding, &body)
                .await
                .unwrap_or_else(|refusal| panic!("{method}: {refusal:?}"));
            serde_json::from_str::<Value>(&reply).unwrap()
        }
    };
    call(
        "session.send",
        json!({"prompt": "hello", "send_id": "s-1",
            "model": {"provider": "anthropic", "model": "claude-haiku-5-5"}}),
    )
    .await;
    let reference = binding.session_ref().unwrap();
    let send = call("session.send_status", json!({"send_id": "s-1"})).await;
    drop(runner.send_gate(&reference).await);
    let run = send["run_id"].as_str().unwrap().to_owned();
    // The host stores the prompt and a model step carries it: it lands.
    let handed = reporting.handed.lock().unwrap().clone();
    assert_eq!(handed.len(), 1, "the send's prompt was handed over");
    ledger
        .lock()
        .unwrap()
        .land_named(
            &handed[0],
            thalamus_harness::ledger::HostDeliveryMetadata {
                encoding: "test".into(),
                message_id: thalamus_harness::contract::MessageId("m-1".into()),
                part_id: String::new(),
            },
            crate::now(),
        )
        .unwrap();
    {
        use crate::bridge::shim_v4::{Batch, Message, WindowIngest};
        let prompt = json!({"role": "user", "content": "hello"});
        let lineage = runner.session(&reference).unwrap().unwrap().lineage;
        runner
            .batch(
                &reference,
                Batch {
                    historical: false,
                    lineage,
                    base: None,
                    messages: vec![Message {
                        mid: "m-1".into(),
                        live: false,
                        point_read: false,
                        tag_rendered: None,
                        digest: store::transcript::digest(&prompt),
                        edit: None,
                        tags: Vec::new(),
                        message: prompt,
                    }],
                    steps: Vec::new(),
                    refusal: None,
                },
            )
            .await
            .unwrap();
    }
    let state = |runner: &Arc<Runner>| {
        runner
            .store
            .read(&reference, |tx| tx.run::<RunRecord>(&run))
            .unwrap()
            .map(|record| record.state)
    };
    for _ in 0..100 {
        runner.observe(&reference).await;
        if state(&runner).as_deref() == Some("active") {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_eq!(state(&runner).as_deref(), Some("active"));
    runner.observe(&reference).await;
    assert_eq!(
        state(&runner).as_deref(),
        Some("active"),
        "no end reported yet"
    );
    // Its prompt landed in a stored message, so the send has left the session's live
    // sends: the host is still asked about its delivery.
    let live: Vec<SendRecord> = runner.store.read(&reference, |tx| tx.live_sends()).unwrap();
    assert!(live.is_empty(), "{live:?}");
    *reporting.ended.lock().unwrap() = Some(host::TurnEnding::Completed);
    runner.observe(&reference).await;
    let status = call("run.status", json!({"run_id": run})).await;
    assert_eq!(status["state"], "completed", "{status}");
    let asked = reporting.asked.lock().unwrap().clone();
    assert!(
        asked.last().is_some_and(|deliveries| deliveries.len() == 1),
        "the host was asked about the run's delivery: {asked:?}"
    );
}

/// A run whose prompt the host's own turn took and ended without asking the model (as
/// Claude Code does with a line it runs as one of its commands) never starts: once the
/// idle host says so, it ends instead of waiting as `pending` forever with later sends
/// queued behind it. A turn the host says completed ends the run `error` with
/// `prompt_not_sent` (no model step ran, so it can't be `completed`); one the host stopped
/// ends `interrupted` with its reason. A proved refusal also settles the delivery
/// without losing the host's error. Each next send starts its own run.
#[tokio::test]
async fn a_run_whose_prompt_the_hosts_turn_ended_unsent_ends() {
    let dir = tempfile::tempdir().unwrap();
    let (store, ledger) = crate::tests::open(&dir.path().join("store.db"));
    let reporting = Arc::new(ReportingHost::new(ledger.clone()));
    let runner = Runner::with_hosts(
        store.clone(),
        crate::high_water::test_handle(&store),
        ledger.clone(),
        BTreeMap::from([(
            crate::runner::host::CLAUDE_CODE.into(),
            reporting.clone() as Arc<dyn host::Host>,
        )]),
        None,
    )
    .unwrap();
    let project = dir.path().join("project");
    std::fs::create_dir_all(&project).unwrap();
    let mut binding = stand_in::owner();
    binding.identity =
        subc_protocol::BindIdentity::new(crate::runner::host::CLAUDE_CODE, "unsent-session");
    binding.set_folder(&project);
    let reference = binding.session_ref().unwrap();
    let call = |method: &'static str, params: Value| {
        let runner = runner.clone();
        let binding = binding.clone();
        async move {
            let body = serde_json::to_vec(&json!({"method": method, "params": params})).unwrap();
            let reply = runner
                .dispatch(&binding, &body)
                .await
                .unwrap_or_else(|refusal| panic!("{method}: {refusal:?}"));
            serde_json::from_str::<Value>(&reply).unwrap()
        }
    };
    let send = |prompt: &'static str, send_id: &'static str| {
        call(
            "session.send",
            json!({"prompt": prompt, "send_id": send_id,
                "model": {"provider": "anthropic", "model": "claude-haiku-5-5"}}),
        )
    };
    let run_of = |send_id: &'static str| async move {
        call("session.send_status", json!({"send_id": send_id})).await["run_id"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    send("/clear", "s-1").await;
    drop(runner.send_gate(&reference).await);
    let first = run_of("s-1").await;
    assert_eq!(reporting.handed.lock().unwrap().len(), 1, "handed over");
    for _ in 0..3 {
        runner.observe(&reference).await;
    }
    assert_eq!(
        reported_run_state(&runner, &reference, &first).as_deref(),
        Some("pending"),
        "the host said nothing yet"
    );
    *reporting.unsent.lock().unwrap() = Some(host::TurnEnding::Completed);
    runner.observe(&reference).await;
    let status = call("run.status", json!({"run_id": first})).await;
    assert_eq!(status["state"], "error", "{status}");
    assert_eq!(
        status["error"]["provider_code"],
        super::events::PROMPT_NOT_SENT,
        "{status}"
    );
    assert_eq!(status["error"]["class"], "permanent", "{status}");
    let result = call("run.result", json!({"run_id": first})).await;
    assert_eq!(result["state"], "error", "{result}");
    // The next send isn't held behind the ended run: it is handed over as its own run.
    *reporting.unsent.lock().unwrap() = None;
    send("/compact", "s-2").await;
    let second = run_of("s-2").await;
    assert_ne!(second, first);
    for _ in 0..100 {
        runner.observe(&reference).await;
        if reporting.handed.lock().unwrap().len() == 2 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_eq!(
        reporting.handed.lock().unwrap().len(),
        2,
        "the next send ran"
    );
    *reporting.unsent.lock().unwrap() = Some(host::TurnEnding::Interrupted);
    runner.observe(&reference).await;
    let status = call("run.status", json!({"run_id": second})).await;
    assert_eq!(status["state"], "interrupted", "{status}");
    assert!(status["reason"].is_string(), "{status}");

    *reporting.unsent.lock().unwrap() = None;
    send("refused before landing", "s-3").await;
    let delivery = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            runner.observe(&reference).await;
            if let Some(id) = reporting.handed.lock().unwrap().get(2).cloned() {
                break id;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the third prompt was not handed over");
    let third = run_of("s-3").await;
    use thalamus_harness::ledger::{NotSentReason, ReceiptState};
    let receipt_state = || {
        ledger
            .lock()
            .unwrap()
            .record(&delivery)
            .unwrap()
            .unwrap()
            .state
    };
    assert_eq!(receipt_state(), ReceiptState::HandedToHost);
    *reporting.refused_unsent.lock().unwrap() = Some((
        delivery.clone(),
        cortexkit_role_llm_runner::run::RunError::new(
            "auth_required",
            "the provider refused this login",
            "provider_error",
        ),
    ));
    runner.observe(&reference).await;
    let status = call("run.status", json!({"run_id": third})).await;
    assert_eq!(status["state"], "error", "{status}");
    assert_eq!(status["error"]["class"], "auth_required", "{status}");
    assert_eq!(
        status["error"]["provider_code"], "provider_error",
        "{status}"
    );
    let send_status = call("send.status", json!({"send_id": "s-3"})).await;
    assert_eq!(send_status["state"], "not_delivered", "{send_status}");
    assert_eq!(send_status["reason"], "host_refused", "{send_status}");
    assert!(send_status["delivered"].is_null(), "{send_status}");
    assert_eq!(
        receipt_state(),
        ReceiptState::NotSent {
            reason: NotSentReason::AdapterRefused {
                refusal: thalamus_harness::contract::DeliverError::NotAdmitted
            },
        }
    );
}

/// Land the `index`th delivery `reporting` was handed as host message `mid`, store that
/// prompt as the session's newest message, and observe until run `run` is active.
async fn start_reported_turn(
    runner: &Arc<Runner>,
    reporting: &ReportingHost,
    reference: &str,
    index: usize,
    mid: &str,
    run: &str,
) {
    use crate::bridge::shim_v4::{Batch, Message, WindowIngest};
    drop(runner.send_gate(reference).await);
    let handed = reporting.handed.lock().unwrap()[index].clone();
    reporting
        .ledger
        .lock()
        .unwrap()
        .land_named(
            &handed,
            thalamus_harness::ledger::HostDeliveryMetadata {
                encoding: "test".into(),
                message_id: thalamus_harness::contract::MessageId(mid.into()),
                part_id: String::new(),
            },
            crate::now(),
        )
        .unwrap();
    let prompt = json!({"role": "user", "content": format!("prompt {mid}")});
    let lineage = runner.session(reference).unwrap().unwrap().lineage;
    runner
        .batch(
            reference,
            Batch {
                historical: false,
                lineage,
                base: None,
                messages: vec![Message {
                    mid: mid.into(),
                    live: false,
                    point_read: false,
                    tag_rendered: None,
                    digest: store::transcript::digest(&prompt),
                    edit: None,
                    tags: Vec::new(),
                    message: prompt,
                }],
                steps: Vec::new(),
                refusal: None,
            },
        )
        .await
        .unwrap();
    for _ in 0..100 {
        runner.observe(reference).await;
        if reported_run_state(runner, reference, run).as_deref() == Some("active") {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!(
        "run {run} never became active: {:?}",
        reported_run_state(runner, reference, run)
    );
}

fn reported_run_state(runner: &Arc<Runner>, reference: &str, run: &str) -> Option<String> {
    runner
        .store
        .read(reference, |tx| tx.run::<RunRecord>(run))
        .unwrap()
        .map(|record| record.state)
}

/// A turn the host reports it failed ends its run `error` with the host's error. That
/// holds when a later host prompt already started, the host busy again (a later turn's
/// start only says the turn is over, not how), and when the idle backstop is due in the
/// same pass. A run its caller cancelled still ends `cancelled`, and one whose model step
/// the runner refused ends with that refusal.
#[tokio::test]
async fn a_failed_turn_the_host_reports_beats_a_later_start_and_the_idle_backstop() {
    use crate::bridge::shim_v4::{Batch, Message, WindowIngest};

    let dir = tempfile::tempdir().unwrap();
    let (store, ledger) = crate::tests::open(&dir.path().join("store.db"));
    let reporting = Arc::new(ReportingHost::new(ledger.clone()));
    let later = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let clock = {
        let later = later.clone();
        Arc::new(move || crate::now().0 + later.load(std::sync::atomic::Ordering::SeqCst))
    };
    let runner = Runner::with_hosts_and_clock(
        store.clone(),
        crate::high_water::test_handle(&store),
        ledger.clone(),
        BTreeMap::from([(
            crate::runner::host::CLAUDE_CODE.into(),
            reporting.clone() as Arc<dyn host::Host>,
        )]),
        None,
        clock,
    )
    .unwrap();
    let project = dir.path().join("project");
    std::fs::create_dir_all(&project).unwrap();
    let mut binding = tests::owner();
    binding.identity =
        subc_protocol::BindIdentity::new(crate::runner::host::CLAUDE_CODE, "reporting-failures");
    binding.set_folder(&project);
    let reference = binding.session_ref().unwrap();
    let call = |method: &'static str, params: Value| {
        let runner = runner.clone();
        let binding = binding.clone();
        async move {
            let body = serde_json::to_vec(&json!({"method": method, "params": params})).unwrap();
            let reply = runner
                .dispatch(&binding, &body)
                .await
                .unwrap_or_else(|refusal| panic!("{method}: {refusal:?}"));
            serde_json::from_str::<Value>(&reply).unwrap()
        }
    };
    let send = |send_id: &'static str| {
        let call = &call;
        async move {
            call(
                "session.send",
                json!({"prompt": send_id, "send_id": send_id,
                    "model": {"provider": "anthropic", "model": "claude-haiku-5-5"}}),
            )
            .await;
            let status = call("session.send_status", json!({"send_id": send_id})).await;
            status["run_id"]
                .as_str()
                .unwrap_or_else(|| panic!("{send_id} has no run: {status}"))
                .to_owned()
        }
    };
    let failed = |message: &str| {
        host::TurnEnding::Failed(Box::new(cortexkit_role_llm_runner::run::RunError::new(
            "permanent",
            message,
            "unknown",
        )))
    };
    let set_busy = |busy: bool| {
        reporting
            .busy
            .store(busy, std::sync::atomic::Ordering::SeqCst)
    };

    // The first run is under way when the next send is queued behind it.
    let first = send("first").await;
    start_reported_turn(&runner, &reporting, &reference, 0, "m-1", &first).await;
    set_busy(true);
    let queued = call(
        "session.send",
        json!({"prompt": "second", "send_id": "second",
            "model": {"provider": "anthropic", "model": "claude-haiku-5-5"}}),
    )
    .await;
    assert_eq!(queued["state"], "pending", "{queued}");
    assert!(queued["submission_id"].is_string(), "{queued}");
    assert!(queued.get("run_id").is_none(), "{queued}");
    assert_eq!(
        reporting.handed.lock().unwrap().len(),
        1,
        "the runner holds the next prompt"
    );
    // The host fails the first turn and starts an unrelated prompt at once: the pass
    // that sees the later start is the first to hear of the failure. A busy-session
    // queue send is held by the runner, so it cannot supply this later host start.
    reporting
        .by_prompt
        .lock()
        .unwrap()
        .insert("m-1".into(), failed("the first turn failed"));
    let prompt = json!({"role": "user", "content": "an unrelated host prompt"});
    let lineage = runner.session(&reference).unwrap().unwrap().lineage;
    runner
        .batch(
            &reference,
            Batch {
                historical: false,
                lineage,
                base: None,
                messages: vec![Message {
                    mid: "m-unrelated".into(),
                    live: false,
                    point_read: false,
                    tag_rendered: None,
                    digest: store::transcript::digest(&prompt),
                    edit: None,
                    tags: Vec::new(),
                    message: prompt,
                }],
                steps: Vec::new(),
                refusal: None,
            },
        )
        .await
        .unwrap();
    runner.observe(&reference).await;
    let status = call("run.status", json!({"run_id": first})).await;
    assert_eq!(status["state"], "error", "{status}");
    assert_eq!(
        status["error"]["message"], "the first turn failed",
        "{status}"
    );
    assert!(status["reason"].is_null(), "{status}");

    // Once the host is idle, the held send starts its own turn.
    set_busy(false);
    runner.observe(&reference).await;
    let status = call("session.send_status", json!({"send_id": "second"})).await;
    let second = status["run_id"]
        .as_str()
        .unwrap_or_else(|| panic!("the held send has no run: {status}"))
        .to_owned();
    assert_ne!(second, first);
    assert_eq!(reporting.handed.lock().unwrap().len(), 2);
    start_reported_turn(&runner, &reporting, &reference, 1, "m-2", &second).await;

    // The second turn fails as the host has been idle past the backstop.
    runner.observe(&reference).await;
    assert_eq!(
        reported_run_state(&runner, &reference, &second).as_deref(),
        Some("active")
    );
    later.store(10 * 60 * 1000, std::sync::atomic::Ordering::SeqCst);
    reporting
        .by_prompt
        .lock()
        .unwrap()
        .insert("m-2".into(), failed("the second turn failed"));
    runner.observe(&reference).await;
    let status = call("run.status", json!({"run_id": second})).await;
    assert_eq!(status["state"], "error", "{status}");
    assert_eq!(
        status["error"]["message"], "the second turn failed",
        "{status}"
    );

    // A run its caller cancels ends `cancelled`, though the host reports its turn failed.
    let third = send("third").await;
    start_reported_turn(&runner, &reporting, &reference, 2, "m-3", &third).await;
    set_busy(true);
    reporting
        .by_prompt
        .lock()
        .unwrap()
        .insert("m-3".into(), failed("the stopped turn failed"));
    assert_eq!(call("run.cancel", json!({"run_id": third})).await, "ack");
    let status = call("run.status", json!({"run_id": third})).await;
    assert_eq!(status["state"], "cancelled", "{status}");

    // A run whose model step the runner refused ends with that refusal, by code, though
    // the host reports the failed turn the refusal caused and is busy again.
    let fourth = send("fourth").await;
    start_reported_turn(&runner, &reporting, &reference, 3, "m-4", &fourth).await;
    reporting
        .by_prompt
        .lock()
        .unwrap()
        .insert("m-4".into(), failed("the refused turn failed"));
    runner.refuse_step(&reference, "a_test_refusal");
    runner.observe(&reference).await;
    let status = call("run.status", json!({"run_id": fourth})).await;
    assert_eq!(status["state"], "error", "{status}");
    assert_eq!(status["error"]["provider_code"], "step_refused", "{status}");
}

/// A host that answers how a turn ended from memory (as OpenCode 2 does) is asked while
/// the observation pass holds the session's lock: the pass doesn't release the lock for
/// the question, so it makes no wait on the host and no recheck of the session for it. A
/// host whose answer needs I/O (Claude Code) is still asked with the lock released: one
/// wait more per active run. The answer from memory ends the run as the host reports.
#[tokio::test]
async fn a_host_answering_turn_endings_from_memory_is_asked_under_the_session_lock() {
    let dir = tempfile::tempdir().unwrap();
    let (store, ledger) = crate::tests::open(&dir.path().join("store.db"));
    let reporting = Arc::new(ReportingHost::new(ledger.clone()));
    let runner = Runner::with_hosts(
        store.clone(),
        crate::high_water::test_handle(&store),
        ledger.clone(),
        BTreeMap::from([(
            crate::runner::host::CLAUDE_CODE.into(),
            reporting.clone() as Arc<dyn host::Host>,
        )]),
        None,
    )
    .unwrap();
    let project = dir.path().join("project");
    std::fs::create_dir_all(&project).unwrap();
    let mut binding = tests::owner();
    binding.identity =
        subc_protocol::BindIdentity::new(crate::runner::host::CLAUDE_CODE, "reporting-locally");
    binding.set_folder(&project);
    let reference = binding.session_ref().unwrap();
    assert!(reporting
        .watching
        .set((Arc::downgrade(&runner), reference.clone()))
        .is_ok());
    let call = |method: &'static str, params: Value| {
        let runner = runner.clone();
        let binding = binding.clone();
        async move {
            let body = serde_json::to_vec(&json!({"method": method, "params": params})).unwrap();
            let reply = runner
                .dispatch(&binding, &body)
                .await
                .unwrap_or_else(|refusal| panic!("{method}: {refusal:?}"));
            serde_json::from_str::<Value>(&reply).unwrap()
        }
    };
    call(
        "session.send",
        json!({"prompt": "first", "send_id": "first",
            "model": {"provider": "anthropic", "model": "claude-haiku-5-5"}}),
    )
    .await;
    let status = call("session.send_status", json!({"send_id": "first"})).await;
    let run = status["run_id"].as_str().unwrap().to_owned();
    start_reported_turn(&runner, &reporting, &reference, 0, "m-1", &run).await;
    // A pass with nothing new first, so that the two passes measured below do the same
    // work apart from how the host is asked.
    runner.observe(&reference).await;
    let mut waits = Vec::new();
    for local in [true, false] {
        reporting
            .local
            .store(local, std::sync::atomic::Ordering::SeqCst);
        let before = super::io_phase::io_waits(&reference);
        runner.observe(&reference).await;
        waits.push(super::io_phase::io_waits(&reference) - before);
        assert_eq!(
            reported_run_state(&runner, &reference, &run).as_deref(),
            Some("active")
        );
    }
    assert_eq!(
        waits[1],
        waits[0] + 1,
        "asking the host from memory must release the session's lock once less than asking \
         it by I/O; releases (from memory, by I/O): {waits:?}"
    );
    let how = reporting.asked_how.lock().unwrap().clone();
    assert!(how.len() >= 2, "{how:?}");
    assert_eq!(
        how[how.len() - 2..],
        [(true, true), (false, false)],
        "(asked from memory, the session's lock held) for the last two passes: {how:?}"
    );
    // The answer from memory ends the run.
    reporting
        .local
        .store(true, std::sync::atomic::Ordering::SeqCst);
    reporting.by_prompt.lock().unwrap().insert(
        "m-1".into(),
        host::TurnEnding::Failed(Box::new(cortexkit_role_llm_runner::run::RunError::new(
            "permanent",
            "the turn failed",
            "unknown",
        ))),
    );
    runner.observe(&reference).await;
    let status = call("run.status", json!({"run_id": run})).await;
    assert_eq!(status["state"], "error", "{status}");
    assert_eq!(status["error"]["message"], "the turn failed", "{status}");
    assert_eq!(
        reporting.asked_how.lock().unwrap().last(),
        Some(&(true, true))
    );
}

/// A runner over `reporting`, with a stand-in router, and the owner's binding to one of
/// its Claude Code sessions.
fn routed_runner(
    dir: &std::path::Path,
    reporting: &Arc<ReportingHost>,
    store: &Arc<cortexkit_store::SqliteStore>,
    ledger: &crate::management::SharedLedger,
    session: &str,
) -> (
    Arc<Runner>,
    Arc<crate::routing::tests::Fake>,
    Arc<crate::routing::Relay>,
    Binding,
) {
    let runner = Runner::with_hosts(
        store.clone(),
        crate::high_water::test_handle(store),
        ledger.clone(),
        BTreeMap::from([(
            crate::runner::host::CLAUDE_CODE.into(),
            reporting.clone() as Arc<dyn host::Host>,
        )]),
        None,
    )
    .unwrap();
    let fake = crate::routing::tests::Fake::new();
    let relay = crate::routing::Relay::new(fake.clone());
    runner.set_routing(relay.clone());
    let project = dir.join("project");
    std::fs::create_dir_all(&project).unwrap();
    let mut binding = tests::owner();
    binding.identity = subc_protocol::BindIdentity::new(crate::runner::host::CLAUDE_CODE, session);
    binding.set_folder(&project);
    (runner, fake, relay, binding)
}

async fn dispatch(runner: &Arc<Runner>, binding: &Binding, method: &str, params: Value) -> Value {
    let body = serde_json::to_vec(&json!({"method": method, "params": params})).unwrap();
    let reply = runner
        .dispatch(binding, &body)
        .await
        .unwrap_or_else(|refusal| panic!("{method}: {refusal:?}"));
    serde_json::from_str(&reply).unwrap()
}

/// Claude Code's prompt lands only once a model request has carried it, so a run's first
/// request reaches the gateway while the run is still pending. Account admission takes
/// that request as the run's own: routing is asked, its answer is bound to the run, and
/// the run ending before it ever started (here the host refused its prompt) still
/// releases it.
#[tokio::test]
async fn a_runs_first_request_is_admitted_for_it_before_its_prompt_lands() {
    use crate::routing::{Admission, Choice};
    let dir = tempfile::tempdir().unwrap();
    let (store, ledger) = crate::tests::open(&dir.path().join("store.db"));
    let reporting = Arc::new(ReportingHost::new(ledger.clone()));
    let (runner, fake, relay, binding) = routed_runner(
        dir.path(),
        &reporting,
        &store,
        &ledger,
        "routed-first-request",
    );
    let reference = binding.session_ref().unwrap();
    let model = "claude-haiku-5-5";
    let admit = || runner.admit_account(&reference, "anthropic", model, Some(200), None, true);
    assert_eq!(admit().await, Admission::NoRun, "no run yet");
    // The host is busy while it holds the prompt, so it isn't asked about a refusal yet.
    *reporting.refusal.lock().unwrap() =
        Some(json!({"name": "provider.invalid-request", "data": {"message": "refused"}}));
    reporting
        .busy
        .store(true, std::sync::atomic::Ordering::SeqCst);
    dispatch(
        &runner,
        &binding,
        "session.send",
        json!({"prompt": "hello", "send_id": "s-1",
            "model": {"provider": "anthropic", "model": model}}),
    )
    .await;
    let status = dispatch(
        &runner,
        &binding,
        "session.send_status",
        json!({"send_id": "s-1"}),
    )
    .await;
    let run = status["run_id"].as_str().unwrap().to_owned();
    drop(runner.send_gate(&reference).await);
    assert_eq!(reporting.handed.lock().unwrap().len(), 1);
    assert_eq!(
        reported_run_state(&runner, &reference, &run).as_deref(),
        Some("pending"),
        "the prompt hasn't landed"
    );
    let routed = Choice {
        account_id: "a".into(),
        credential_id: "c".into(),
        paid_credits: false,
        method: None,
        provider: None,
    };
    assert_eq!(admit().await, Admission::Chosen(routed.clone()));
    // The gateway has an account before any reply or served report exists. Routing
    // must hear its start now, even if the prompt never lands.
    crate::routing::tests::flush_starts(&relay);
    let started = fake.observations(1).await;
    assert_eq!(started.len(), 1);
    let admission = started[0]["admission_id"].as_str().unwrap();
    assert_eq!(
        started[0],
        json!({"kind": "admission_started", "run_id": run,
        "admission_id": admission, "event_id": format!("{admission}:handed:admission_started")})
    );
    assert_eq!(
        relay.run_choice(&reference, &run, "anthropic", model),
        Some(routed),
        "routing's answer is bound to the run"
    );
    let asked = fake
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, method, _)| method == "route.account_for")
        .count();
    assert_eq!(asked, 1);
    // The host turns out to have refused the prompt: the run ends from pending, and its
    // admission is released.
    reporting
        .busy
        .store(false, std::sync::atomic::Ordering::SeqCst);
    runner.observe(&reference).await;
    assert_eq!(
        reported_run_state(&runner, &reference, &run).as_deref(),
        Some("error")
    );
    let observed = fake.observations(2).await;
    assert_eq!(observed.len(), 2);
    assert_eq!(observed[1]["kind"], "run_finished", "{observed:?}");
    assert_eq!(observed[1]["run_id"], run.as_str());
    assert_eq!(observed[1]["admission_id"], admission);
    assert_eq!(relay.run_choice(&reference, &run, "anthropic", model), None);
    assert_eq!(admit().await, Admission::NoRun);
}

/// A pending run whose prompt the host hasn't taken yet has sent nothing, so a model
/// request then is no request of its: admission still answers that there is no run.
#[tokio::test]
async fn a_run_whose_prompt_the_host_has_not_taken_has_no_request_to_admit() {
    use crate::routing::Admission;
    let dir = tempfile::tempdir().unwrap();
    let (store, ledger) = crate::tests::open(&dir.path().join("store.db"));
    let reporting = Arc::new(ReportingHost::new(ledger.clone()));
    let (runner, fake, _relay, binding) =
        routed_runner(dir.path(), &reporting, &store, &ledger, "routed-untaken");
    let reference = binding.session_ref().unwrap();
    reporting
        .accept_only
        .store(true, std::sync::atomic::Ordering::SeqCst);
    dispatch(
        &runner,
        &binding,
        "session.send",
        json!({"prompt": "hello", "send_id": "s-1",
            "model": {"provider": "anthropic", "model": "claude-haiku-5-5"}}),
    )
    .await;
    // The send names its run only once the run starts, so the run is read from its record.
    let runs: Vec<RunRecord> = runner.store.read(&reference, |tx| tx.live_runs()).unwrap();
    assert_eq!(runs.len(), 1, "{runs:?}");
    let run = runs[0].run_id.clone();
    assert!(reporting.handed.lock().unwrap().is_empty());
    assert_eq!(
        reported_run_state(&runner, &reference, &run).as_deref(),
        Some("pending")
    );
    assert_eq!(
        runner
            .admit_account(
                &reference,
                "anthropic",
                "claude-haiku-5-5",
                Some(200),
                None,
                true
            )
            .await,
        Admission::NoRun
    );
    assert!(
        fake.calls.lock().unwrap().is_empty(),
        "routing was never asked"
    );
}

fn facts_row(mid: &str, content: Value, second: u8, stop: &str, input: u64, output: u64) -> String {
    json!({"type":"assistant", "timestamp":format!("2026-01-01T00:00:{second:02}.000Z"),
        "message":{"id":mid,"role":"assistant","model":"claude-haiku-5-5","content":content,
        "stop_reason":stop,"usage":{"input_tokens":input,"cache_read_input_tokens":0,"cache_creation_input_tokens":0,"output_tokens":output}}}).to_string()
}

fn facts_fixture() -> String {
    let user = says("user", "facts please");
    let call = json!({"type":"tool_use","id":"toolu_facts","name":"echo","input":{"text":"hi"}});
    let answer = json!({"role":"assistant","content":[{"type":"text","text":"calling"},call]});
    let result = json!({"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_facts","content":"not allowed","is_error":true}]});
    [
        json!({"type":"user","message":user}).to_string(),
        request("facts-1", None, 0, &[&user]),
        facts_row("msg_facts_call", json!([{"type":"text","text":"calling"}]), 1, "tool_use", 999, 999),
        facts_row("msg_facts_call", json!([call]), 2, "tool_use", 10, 2),
        json!({"type":"user","timestamp":"2026-01-01T00:00:03.000Z","message":result,
            "permissionDecision":{"decision":"deny","source":"config","reasonType":"rule","ruleSource":"cliArg"}}).to_string(),
        request("facts-2", Some("facts-1"), 1, &[&answer,&result]),
        { let mut row: Value = serde_json::from_str(&facts_row("msg_facts_final", json!([{"type":"text","text":"finished"}]), 4, "end_turn", 20, 4)).unwrap(); row["requestRef"] = json!("facts-2"); row.to_string() },
    ].join("\n") + "\n"
}

fn own_fact_turn(rig: &Rig, user: &Value) {
    own_fact_turn_as(rig, user, "facts-run");
}

fn own_fact_turn_as(rig: &Rig, user: &Value, run_id: &str) {
    let session = rig.runner.session(&rig.reference()).unwrap().unwrap();
    rig.runner
        .store
        .write(&rig.reference(), |tx| {
            let mid = crate::claude_code::journal::message_hash(user);
            let run: RunRecord =
                serde_json::from_value(json!({"run_id":run_id, "lineage":session.lineage,
                "send_id":"", "state":"active", "start_message":mid}))
                .unwrap();
            tx.put_run_state(&run.run_id, &run)?;
            tx.bind_mid_owner(&mid, &run.run_id, None)
        })
        .unwrap();
}

#[tokio::test]
async fn budget_pricing_reads_a_claude_code_step_from_the_journal_without_payer() {
    let user = says("user", "Please reply");
    let mut ask: Value = serde_json::from_str(&request("held-ask", None, 0, &[&user])).unwrap();
    ask["timestamp"] = json!("2026-01-01T00:00:00.000Z");
    let mut row: Value = serde_json::from_str(&facts_row(
        "msg_held",
        says("assistant", "Reply")["content"].clone(),
        1,
        "end_turn",
        11,
        7,
    ))
    .unwrap();
    row["requestRef"] = json!("held-ask");
    let text = format!("{}\n{ask}\n{row}\n", json!({"type":"user", "message":user}));
    let rig = Rig::new(&text).await;
    own_fact_turn(&rig, &user);
    let reference = rig.reference();
    rig.runner
        .store
        .write(&reference, |tx| {
            let mut run: RunRecord = tx.run_state("facts-run")?.unwrap();
            run.budget_hold = Some(crate::routing::PlacedHold {
                hold_id: "hold".into(),
                admission_id: "admission".into(),
                expires_at_ms: u64::MAX,
                owner: None,
                first_step: None,
            });
            tx.put_run_state(&run.run_id, &run)
        })
        .unwrap();
    assert!(rig.runner.payer().is_none());
    rig.catch_up().await;
    assert_eq!(
        rig.runner.entry_runs(&reference).last(),
        Some(&("msg_held".into(), Some("facts-run".into())))
    );

    use super::effort_catalog::{Catalog, PricingCatalog};
    rig.runner
        .set_effort_catalog(Catalog::new(Arc::new(PricingCatalog::default())));
    let step = rig
        .runner
        .store
        .snapshot(&reference, |tx| tx.previous_held_step("facts-run", 2))
        .unwrap()
        .expect("the real journal decoder supplied the predecessor's usage");
    assert_eq!(
        (&*step.provider, &*step.model),
        ("anthropic", "claude-haiku-5-5")
    );
    assert_eq!(
        (step.usage.input_tokens, step.usage.output_tokens),
        (Some(11), Some(7))
    );
    assert_eq!(
        rig.runner
            .price_held_step(&step, std::time::Duration::from_millis(300))
            .await,
        Some(57_000)
    );
}

fn refusal_journal(prompt: &Value) -> String {
    let mut refusal: Value = serde_json::from_str(&facts_row(
        "msg_refused",
        says("assistant", "declined")["content"].clone(),
        1,
        "refusal",
        17,
        6,
    ))
    .unwrap();
    refusal["isSidechain"] = json!(false);
    refusal["requestRef"] = json!("request-refused");
    format!(
        "{}\n{}\n{refusal}\n",
        json!({"type":"user", "isSidechain":false, "promptSource":"sdk", "message":prompt}),
        request("request-refused", None, 0, &[prompt]),
    )
}

fn safety_retry_companion(note: &Value) -> Value {
    json!({"type":"user", "isSidechain":false, "isMeta":true, "turnCompanion":true,
        "refusedMessageId":"msg_refused", "message":note})
}

fn safety_retry_request(note: &Value) -> String {
    request(
        "request-retry",
        Some("request-refused"),
        1,
        &[&says("assistant", "declined"), note],
    )
}

fn safety_retry_answer() -> String {
    let mut row: Value = serde_json::from_str(&facts_row(
        "msg_retry",
        says("assistant", "answered")["content"].clone(),
        2,
        "end_turn",
        17,
        6,
    ))
    .unwrap();
    row["isSidechain"] = json!(false);
    row["requestRef"] = json!("request-retry");
    row["message"]["model"] = json!("claude-other-model");
    row.to_string()
}

#[tokio::test]
async fn claude_safety_retry_inherits_run_across_intake_batches() {
    let prompt = says("user", "first prompt");
    let note = says("user", "The previous answer was stopped.");
    let note_mid = crate::claude_code::journal::message_hash(&note);
    let rig = Rig::new(&refusal_journal(&prompt)).await;
    own_fact_turn(&rig, &prompt);
    rig.append(&[
        safety_retry_companion(&note).to_string(),
        safety_retry_request(&note),
    ]);
    rig.catch_up().await;

    let owners = rig.runner.entry_runs(&rig.reference());
    assert!(
        owners.contains(&(note_mid.clone(), Some("facts-run".into()))),
        "{owners:?}"
    );
    assert!(!owners.iter().any(|(mid, _)| mid == "msg_retry"));
    assert_eq!(
        rig.runner
            .store
            .snapshot(&rig.reference(), |tx| tx.mid_owner(&note_mid))
            .unwrap(),
        None
    );

    rig.append(&[safety_retry_answer()]);
    rig.catch_up().await;
    let owners = rig.runner.entry_runs(&rig.reference());
    assert_eq!(
        &owners[owners.len() - 2..],
        &[
            (note_mid, Some("facts-run".into())),
            ("msg_retry".into(), Some("facts-run".into()))
        ]
    );
}

#[tokio::test]
async fn claude_safety_retry_text_in_a_real_prompt_still_starts_a_turn() {
    let prompt = says("user", "first prompt");
    let note = says("user", "The previous answer was stopped.");
    let rig = Rig::new(&refusal_journal(&prompt)).await;
    own_fact_turn(&rig, &prompt);
    rig.append(&[
        safety_retry_companion(&note).to_string(),
        safety_retry_request(&note),
        safety_retry_answer(),
    ]);
    rig.catch_up().await;

    rig.append(&[
        json!({"type":"user", "isSidechain":false, "promptSource":"sdk", "message":note})
            .to_string(),
        request(
            "request-next",
            Some("request-retry"),
            3,
            &[&says("assistant", "answered"), &note],
        ),
    ]);
    rig.catch_up().await;
    let mid = crate::claude_code::journal::message_hash(&note);
    let owners = rig.runner.entry_runs(&rig.reference());
    assert!(
        owners.contains(&(mid.clone(), Some("facts-run".into()))),
        "{owners:?}"
    );
    assert_eq!(
        owners.last(),
        Some(&(format!("{mid}.1"), None)),
        "{owners:?}"
    );
}

#[tokio::test]
async fn claude_safety_retry_refusal_followed_by_real_prompt_uses_new_run() {
    let first = says("user", "first prompt");
    let next = says("user", "unrelated prompt");
    let rig = Rig::new(&refusal_journal(&first)).await;
    own_fact_turn(&rig, &first);
    own_fact_turn_as(&rig, &next, "next-run");
    let answer = facts_row(
        "msg_next",
        says("assistant", "next answer")["content"].clone(),
        2,
        "end_turn",
        8,
        3,
    );
    let mut answer: Value = serde_json::from_str(&answer).unwrap();
    answer["requestRef"] = json!("request-next");
    rig.append(&[
        json!({"type":"user", "isSidechain":false, "promptSource":"sdk", "message":next})
            .to_string(),
        request(
            "request-next",
            Some("request-refused"),
            1,
            &[&says("assistant", "declined"), &next],
        ),
        answer.to_string(),
    ]);
    rig.catch_up().await;
    let owners = rig.runner.entry_runs(&rig.reference());
    assert!(
        owners.contains(&("msg_refused".into(), Some("facts-run".into()))),
        "{owners:?}"
    );
    assert_eq!(
        owners.last(),
        Some(&("msg_next".into(), Some("next-run".into()))),
        "{owners:?}"
    );
}

#[tokio::test]
async fn claude_safety_retry_meta_alone_does_not_continue_the_turn() {
    let prompt = says("user", "first prompt");
    let note = says("user", "The previous answer was stopped.");
    let rig = Rig::new(&refusal_journal(&prompt)).await;
    own_fact_turn(&rig, &prompt);
    rig.append(&[
        json!({"type":"user", "isSidechain":false, "isMeta":true, "message":note}).to_string(),
        safety_retry_request(&note),
        safety_retry_answer(),
    ]);
    rig.catch_up().await;
    let owners = rig.runner.entry_runs(&rig.reference());
    let note_mid = crate::claude_code::journal::message_hash(&note);
    assert_eq!(
        &owners[owners.len() - 3..],
        &[
            ("msg_refused".into(), Some("facts-run".into())),
            (note_mid, None),
            ("msg_retry".into(), None)
        ]
    );
}

#[tokio::test]
async fn claude_safety_retry_deferred_attribution_reads_the_journal() {
    let first = says("user", "first prompt");
    let note = says("user", "The previous answer was stopped.");
    let next = says("user", "unrelated prompt");
    let rig = Rig::new(&refusal_journal(&first)).await;
    rig.append(&[
        safety_retry_companion(&note).to_string(),
        safety_retry_request(&note),
        safety_retry_answer(),
        json!({"type":"user", "isSidechain":false, "promptSource":"sdk", "message":next})
            .to_string(),
        request(
            "request-next",
            Some("request-retry"),
            3,
            &[&says("assistant", "answered"), &next],
        ),
    ]);
    rig.catch_up().await;
    let reference = rig.reference();
    let session = rig.runner.session(&reference).unwrap().unwrap();
    let first_mid = crate::claude_code::journal::message_hash(&first);
    let note_mid = crate::claude_code::journal::message_hash(&note);
    let next_mid = crate::claude_code::journal::message_hash(&next);
    let codec = store::entry_codec::for_session(&session).unwrap();
    assert!(rig
        .runner
        .entry_runs(&reference)
        .iter()
        .all(|(_, owner)| owner.is_none()));
    let attributed = rig
        .runner
        .store
        .write(&reference, |tx| {
            tx.tx.execute(
                "INSERT INTO harness_runner_run(session_ref,run_id,seq,record)
                 VALUES (?1,'facts-run',1,'{}')",
                [&reference],
            )?;
            tx.attribute_turn(&session.lineage, &first_mid, "facts-run", codec)
        })
        .unwrap();
    assert_eq!(
        attributed
            .iter()
            .map(|entry| entry.mid.as_str())
            .collect::<Vec<_>>(),
        [
            first_mid.as_str(),
            "msg_refused",
            note_mid.as_str(),
            "msg_retry"
        ]
    );
    let owners = rig.runner.entry_runs(&reference);
    assert_eq!(owners.last(), Some(&(next_mid, None)), "{owners:?}");
    let stored_note: Value = serde_json::from_str(&attributed[2].raw).unwrap();
    assert_eq!(
        stored_note,
        json!({"role":"user", "content":"The previous answer was stopped."})
    );
}

/// An answer written while the module is down has no gateway observation in the new
/// host. Its native request and response rows still supply the hint's timing and model.
#[tokio::test]
async fn a_step_written_while_the_module_is_down_publishes_its_journal_facts_at_intake() {
    use std::io::Write;
    let user = says("user", "recover this step");
    let mut request_row: Value =
        serde_json::from_str(&request("recover-request", None, 0, &[&user])).unwrap();
    request_row["timestamp"] = json!("2026-01-01T00:00:00.123Z");
    request_row["params"] = json!({"model": "claude-from-journal"});
    let prefix = format!(
        "{}\n{request_row}\n",
        json!({"type": "user", "message": user})
    );
    let mut rig = Rig::new(&prefix).await;
    own_fact_turn(&rig, &user);
    rig.host.shutdown().await;
    let mut answer: Value = serde_json::from_str(&facts_row(
        "msg_recovered_step",
        json!([{"type": "text", "text": "recovered answer"}]),
        2,
        "end_turn",
        12,
        3,
    ))
    .unwrap();
    answer["requestRef"] = json!("recover-request");
    answer["message"]["model"] = json!("claude-from-journal");
    writeln!(
        std::fs::OpenOptions::new()
            .append(true)
            .open(&rig.file)
            .unwrap(),
        "{answer}"
    )
    .unwrap();
    rig.restart().await;
    let publisher = crate::session_events::Publisher::open(
        rig._f.store.clone(),
        &crate::health::Health::default(),
    )
    .unwrap();
    rig.runner.set_step_publisher(publisher.clone());
    rig.catch_up().await;
    let queued = match tokio::time::timeout(
        std::time::Duration::from_secs(5),
        publisher.pending_for_test(1),
    )
    .await
    {
        Ok(queued) => queued,
        Err(_) => publisher.pending_for_test(0).await,
    };
    let hints: Vec<_> = queued
        .iter()
        .filter(|notice| notice.event_name == crate::session_events::STEP_FINISHED)
        .map(|notice| {
            cortexkit_role_llm_runner::step_events::decode_step_finished(
                &notice.subject_for("acme", crate::MODULE_ID).unwrap(),
                notice.body.as_bytes(),
            )
            .unwrap()
        })
        .collect();
    assert_eq!(hints.len(), 1, "{queued:?}");
    let hint = &hints[0];
    assert_eq!(hint.session_ref, rig.reference());
    assert_eq!(hint.session, rig.binding.identity.session);
    assert_eq!(hint.run_id, "facts-run");
    assert_eq!(hint.step_id, "msg_recovered_step");
    assert_eq!(hint.model, "claude-from-journal");
    assert_eq!(hint.provider, "anthropic");
    assert_eq!(
        (hint.started_at_ms, hint.finished_at_ms),
        (1_767_225_600_123, 1_767_225_602_000)
    );
    assert_eq!((hint.input_tokens, hint.output_tokens), (Some(12), Some(3)));
    assert_eq!(hint.terminal_status, "completed");
    assert_eq!(
        hint.cache,
        Some(
            cortexkit_role_llm_runner::cache::Report::explicit(300_000)
                .with_warming(cortexkit_role_llm_runner::cache::Warming::new(false))
        )
    );
    rig.catch_up().await;
    assert_eq!(
        publisher.pending_for_test(0).await.len(),
        queued.len(),
        "a replay must not publish twice"
    );
}

// The shared page serializer with display facts, read directly rather than through
// `session.read`, so the tests that use it hold whatever the session's declared groups.
async fn facts_page(runner: &Arc<Runner>, binding: &Binding) -> Value {
    let reference = binding.session_ref().unwrap();
    let session = runner.session(&reference).unwrap().unwrap();
    let page = runner
        .page(
            &reference,
            &session,
            cortexkit_role_llm_runner::read::ReadMode::Range { from_ordinal: 1 },
            50,
            1_000_000,
            cortexkit_role_llm_runner::read::MediaMode::Inline,
            read::ReadOptions {
                display_facts: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    serde_json::from_str(&page).unwrap()
}

#[tokio::test]
async fn claude_row_facts_survive_cold_reads_without_storing_row_data() {
    let rig = Rig::new(&facts_fixture()).await;
    own_fact_turn(&rig, &says("user", "facts please"));
    rig.catch_up().await;
    let read = facts_page(&rig.runner, &rig.binding).await;
    let rows = read["messages"].as_array().unwrap();
    let call = rows
        .iter()
        .find(|entry| entry["mid"] == "msg_facts_call")
        .unwrap();
    let codec =
        store::entry_codec::for_profile(crate::compaction::ANTHROPIC_SERIALIZER_PROFILE).unwrap();
    assert_eq!(
        store::entry_codec::decode_with_id(codec, &call["message"], "msg_facts_call").created,
        0
    );
    assert_eq!(call["completed_at"], 1_767_225_602_000u64);
    assert!(call["tool_times"][0].get("started_at").is_none());
    assert!(call["tool_times"][0].get("finished_at").is_none());
    assert_eq!(
        call["tool_times"][0]["call_key"],
        "msg_facts_call/toolu_facts"
    );
    assert_eq!(call["tool_times"][0]["unanswered"], "denied");
    assert_eq!(
        call["tool_calls"][0]["call_key"],
        "msg_facts_call/toolu_facts"
    );
    assert!(!call["message"].to_string().contains("usage"));
    assert!(!call["message"].to_string().contains("permissionDecision"));
    let run_id = call["run"]["run_id"]
        .as_str()
        .expect("the observed turn owns the answer");
    let status = rig.call("run.status", json!({"run_id":run_id})).await;
    assert_eq!(status["usage"]["steps"], 2);
    assert_eq!(status["usage"]["input_tokens"], 30);
    assert_eq!(status["usage"]["output_tokens"], 6);
    let display = rig
        .call("session.history", json!({"form":"display","limit":50}))
        .await;
    let shown = display["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["mid"] == "msg_facts_call")
        .unwrap();
    assert_eq!(shown["row"]["model"], "claude-haiku-5-5");
    let tool = shown["row"]["parts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|part| part["type"] == "tool_call")
        .unwrap();
    assert_eq!(tool["call_key"], "msg_facts_call/toolu_facts");
    assert_eq!(tool["started_at"], call["tool_times"][0]["started_at"]);
    assert_eq!(tool["finished_at"], call["tool_times"][0]["finished_at"]);
    assert_eq!(tool["unanswered"], "denied");
    let before_usage = rig.call("session.head", json!({})).await["usage"].clone();
    assert_eq!(before_usage["input_tokens"], 30);
    let lineage = rig
        .runner
        .session(&rig.reference())
        .unwrap()
        .unwrap()
        .lineage;
    let aggregates = |runner: &Arc<Runner>| {
        runner
            .store
            .snapshot(&rig.reference(), |tx| {
                Ok((tx.run_facts(&lineage, run_id)?, json!(tx.session_usage()?)))
            })
            .unwrap()
    };
    let before_aggregates = aggregates(&rig.runner);
    assert_eq!(
        before_aggregates
            .0
            .as_ref()
            .unwrap()
            .final_finish
            .as_deref(),
        Some("end_turn")
    );
    let cold = Runner::with_hosts(
        rig._f.store.clone(),
        crate::high_water::test_handle(&rig._f.store),
        rig._f.ledger.clone(),
        BTreeMap::new(),
        None,
    )
    .unwrap();
    let again = facts_page(&cold, &rig.binding).await;
    assert_eq!(again["messages"], read["messages"]);
    assert_eq!(aggregates(&cold), before_aggregates);
}

#[tokio::test]
async fn one_provider_id_with_a_new_body_rewrites_once_and_keeps_call_keys_and_usage() {
    use super::test_providers::{manage_transcript, transcript_changes};

    let user = says("user", "rewrite please");
    let tool = json!({"type":"tool_use","id":"toolu_stable","name":"echo","input":{"text":"hi"}});
    let old = json!({"role":"assistant","content":[{"type":"text","text":"old"},tool]});
    let new = json!({"role":"assistant","content":[{"type":"text","text":"new"},tool]});
    let mut row: Value = serde_json::from_str(&facts_row(
        "msg_stable",
        old["content"].clone(),
        1,
        "tool_use",
        10,
        2,
    ))
    .unwrap();
    row["requestRef"] = json!("rewrite-1");
    let mut first_request: Value =
        serde_json::from_str(&request("rewrite-1", None, 0, &[&user])).unwrap();
    first_request["timestamp"] = json!("2026-01-01T00:00:00.000Z");
    let text = [
        json!({"type":"user","message":user}).to_string(),
        first_request.to_string(),
        row.to_string(),
    ]
    .join("\n")
        + "\n";
    let rig = Rig::new(&text).await;
    own_fact_turn(&rig, &user);
    rig.catch_up().await;
    let before = facts_page(&rig.runner, &rig.binding).await;
    let call_key = before["messages"][1]["tool_times"][0]["call_key"].clone();
    assert_eq!(call_key, "msg_stable/toolu_stable");
    let run_id = before["messages"][1]["run"]["run_id"].as_str().unwrap();
    let usage = rig.call("run.status", json!({"run_id":run_id})).await["usage"].clone();
    assert_eq!(usage["input_tokens"], 10);
    let session_usage = rig.call("session.head", json!({})).await["usage"].clone();
    let version = rig.history_version().await;
    let reference = rig.reference();
    let mc = manage_transcript(&rig.runner, &rig._f.store, &reference).await;
    rig.runner.drain_compaction_notices(&reference).await;
    rig.append(&[
        request("rewrite-source", None, 0, &[&user]),
        facts_row("msg_stable", new["content"].clone(), 2, "tool_use", 10, 2),
        request("rewrite-2", None, 0, &[&user, &new]),
    ]);
    rig.catch_up().await;
    let after = facts_page(&rig.runner, &rig.binding).await;
    assert_eq!(after["messages"][1]["mid"], "msg_stable");
    assert_eq!(after["messages"][1]["message"], new);
    assert_eq!(after["messages"][1]["tool_times"][0]["call_key"], call_key);
    assert_eq!(rig.history_version().await, version + 1);
    rig.catch_up().await;
    assert_eq!(rig.history_version().await, version + 1);
    rig.runner.drain_compaction_notices(&reference).await;
    assert_eq!(
        transcript_changes(&mc),
        [json!({"event": "transcript_changed", "from_ordinal": 2})]
    );
    let lineage = rig
        .runner
        .session(&rig.reference())
        .unwrap()
        .unwrap()
        .lineage;
    rig.runner
        .store
        .write(&rig.reference(), |tx| tx.reproject_runs(&lineage, [run_id]))
        .unwrap();
    assert_eq!(
        rig.call("run.status", json!({"run_id":run_id})).await["usage"],
        usage
    );
    assert_eq!(
        rig.call("session.head", json!({})).await["usage"],
        session_usage
    );
}

#[tokio::test]
async fn claude_code_api_error_counts_only_an_observed_upstream_step() {
    use crate::bridge::shim_v4::{RowKind, StepEnding, StepTiming};
    use crate::claude_code::gateway::GatewaySessions as _;

    for (error, upstream) in [
        (
            "API Error: 400 thalamus gateway: compaction_unavailable",
            false,
        ),
        ("API Error: 500 upstream unavailable", true),
    ] {
        let user = says("user", "try this request");
        let mut request_row: Value =
            serde_json::from_str(&request("request-error", None, 0, &[&user])).unwrap();
        request_row["timestamp"] = json!("2026-01-01T00:00:00.000Z");
        request_row["params"] = json!({"model": "claude-haiku-5-5"});
        let row = json!({"type":"assistant", "timestamp":"2026-01-01T00:00:01.000Z",
            "isSidechain":false, "isApiErrorMessage":true,
            "message":{"id":"error-row","role":"assistant","model":"<synthetic>",
            "content":[{"type":"text","text":error}], "stop_reason":"stop_sequence",
            "usage":{"input_tokens":0,"output_tokens":0}}});
        let text = format!(
            "{}\n{request_row}\n{row}\n",
            json!({"type":"user", "message":user})
        );
        let rig = Rig::new(&text).await;
        own_fact_turn(&rig, &user);
        let reference = rig.reference();
        if upstream {
            rig.host.model_step(
                &reference,
                None,
                "claude-haiku-5-5",
                StepTiming {
                    started_at_ms: 1_767_225_600_100,
                    finished_at_ms: 1_767_225_600_900,
                    ending: StepEnding::Failed,
                },
                None,
            );
        }
        rig.catch_up().await;

        let entries = rig.journal_entries();
        let entry = &entries[1];
        assert_eq!(entry.role, "assistant");
        assert_eq!(entry.mid, entry.hash_mid);
        assert_eq!(
            rig.runner.entry_runs(&reference).last(),
            Some(&(entry.mid.clone(), Some("facts-run".into()))),
        );
        let mut journal = Journal::new(&rig.file);
        journal.refresh().unwrap();
        assert_eq!(
            journal.entry_facts(&entry.mid).unwrap().row_kind,
            Some(RowKind::ApiError)
        );

        let stored_steps: i64 = rig
            ._f
            .store
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT COUNT(*) FROM harness_runner_usage_step WHERE session_ref=?1 AND mid=?2",
                    rusqlite::params![reference, entry.mid],
                    |row| row.get(0),
                )
            })
            .unwrap();
        assert_eq!(stored_steps, i64::from(upstream), "{error}");
        let lineage = rig.runner.session(&reference).unwrap().unwrap().lineage;
        rig.runner
            .store
            .snapshot(&reference, |tx| {
                let session_usage = tx.session_usage()?;
                let facts = tx.run_facts(&lineage, "facts-run")?.unwrap();
                assert_eq!(session_usage.is_some(), upstream, "{error}");
                assert_eq!(facts.usage.steps, 0, "{error}");
                assert_eq!(
                    facts.usage.stopped_steps, None,
                    "no provider reply began: {error}"
                );
                assert_eq!(facts.completed_steps, 0, "{error}");
                assert_eq!(
                    super::cut_steps::decision(tx, &lineage, "facts-run")?,
                    (false, false)
                );
                Ok(())
            })
            .unwrap();
    }
}

#[tokio::test]
async fn a_spend_paused_run_does_not_take_the_gateways_refusal_as_its_error() {
    // The gateway refuses a stopped step with 403 spend_limit, and Claude Code records it
    // as an API error row. A run paused at a spending limit keeps no error from it; any
    // other run still takes its API error.
    for paused in [true, false] {
        let user = says("user", "keep going");
        let row = json!({"type":"assistant","timestamp":"2026-01-01T00:00:01.000Z","isApiErrorMessage":true,
            "requestRef":"stopped-request", "message":{"id":"stopped-id","role":"assistant","model":"<synthetic>",
            "content":[{"type":"text","text":"Failed to authenticate. API Error: 403 thalamus gateway: spend_limit: the run is paused at a spending limit"}],
            "stop_reason":"stop_sequence","usage":{"input_tokens":0,"output_tokens":0}}});
        let text = [
            json!({"type":"user","timestamp":"2026-01-01T00:00:00.000Z","message":user})
                .to_string(),
            request("stopped-request", None, 0, &[&user]),
            row.to_string(),
        ]
        .join("\n")
            + "\n";
        let rig = Rig::new(&text).await;
        own_fact_turn(&rig, &user);
        if paused {
            rig.runner
                .store
                .write(&rig.reference(), |tx| {
                    let mut run: RunRecord = tx.run_state("facts-run")?.unwrap();
                    run.restart = Some(
                        serde_json::from_value(
                            json!({"through": null, "cuts": 0, "kind": "spend", "since_ms": 1}),
                        )
                        .unwrap(),
                    );
                    tx.put_run_state("facts-run", &run)
                })
                .unwrap();
        }
        rig.catch_up().await;
        let run: RunRecord = rig
            .runner
            .store
            .snapshot(&rig.reference(), |tx| tx.run_state("facts-run"))
            .unwrap()
            .unwrap();
        assert_eq!(run.is_spend_paused(), paused);
        assert_eq!(run.error.is_none(), paused, "{:?}", run.error);
        // Nor is its prompt cache kept warm: that costs, too.
        let stopped = rig.runner.stopped_at_spending_limit(&rig.reference());
        assert_eq!(stopped, paused);
    }
}

#[tokio::test]
async fn synthetic_rows_are_not_steps_or_final_replies_and_only_api_errors_set_error() {
    for (api_error, words, is_shown) in [
        (false, "No response requested.", false),
        (true, "API Error: unavailable", true),
        (
            true,
            "API Error: 400 thalamus gateway: the model step was refused (catalog_withdrawn): …",
            false,
        ),
    ] {
        let user = says("user", "synthetic please");
        let row = json!({"type":"assistant","timestamp":"2026-01-01T00:00:01.000Z","isApiErrorMessage":api_error,
            "requestRef":"synthetic-request", "message":{"id":"synthetic-id","role":"assistant","model":"<synthetic>",
            "content":[{"type":"text","text":words}],
            "stop_reason":"end_turn","usage":{"input_tokens":0,"output_tokens":0}}});
        let text = [
            json!({"type":"user","timestamp":"2026-01-01T00:00:00.000Z","message":user})
                .to_string(),
            request("synthetic-request", None, 0, &[&user]),
            row.to_string(),
        ]
        .join("\n")
            + "\n";
        let rig = Rig::new(&text).await;
        own_fact_turn(&rig, &user);
        rig.catch_up().await;
        let read = rig
            .call("session.read", json!({"from_ordinal":1,"limit":50}))
            .await;
        // Apps show a provider's error, but neither Claude Code's filler for an answer nor the
        // gateway's refusal, whose reason the run's end tells.
        let shown = rig.call("session.history", json!({"form":"display"})).await;
        let shown = shown["messages"].as_array().unwrap().len();
        assert_eq!(shown, 1 + usize::from(is_shown), "{words}");
        let run_id = read["messages"][1]["run"]["run_id"].as_str().unwrap();
        let lineage = rig
            .runner
            .session(&rig.reference())
            .unwrap()
            .unwrap()
            .lineage;
        let facts = rig
            .runner
            .store
            .snapshot(&rig.reference(), |tx| tx.run_facts(&lineage, run_id))
            .unwrap()
            .unwrap();
        assert_eq!(facts.usage.steps, 0);
        assert!(facts.final_assistant.is_none());
        rig.runner
            .store
            .write(&rig.reference(), |tx| {
                let mut run = tx.run_state::<RunRecord>(run_id)?.unwrap();
                assert_eq!(run.error.is_some(), api_error);
                run.state = if api_error { "error" } else { "completed" }.into();
                run.ended_at = Some(2_000);
                tx.put_run_state(run_id, &run)
            })
            .unwrap();
        let result = rig.call("run.result", json!({"run_id":run_id})).await;
        if api_error {
            assert!(result["final_message"].is_null(), "{result}");
        } else {
            // Claude's non-API synthetic row is not a model answer. The host completed
            // the turn without recording its last reply, so sealing the run records an
            // empty assistant entry instead of leaving a malformed completed result.
            assert_eq!(result["final_message"]["text"], "", "{result}");
            assert_eq!(result["usage"]["steps"], 0);
            assert_eq!(result["usage"]["unreported_steps"], 0);
            let head = rig.call("session.head", json!({})).await;
            assert!(head["usage"].is_null(), "{head}");
            super::tests::record_host_parity_sample("claude-code-run-result.json", &result);
            let read = rig
                .call("session.read", json!({"from_ordinal":1,"limit":50}))
                .await;
            let final_entry = read["messages"].as_array().unwrap().last().unwrap();
            assert_eq!(final_entry["role"], "assistant", "{read}");
            assert_eq!(final_entry["message"]["content"], json!([]));
            assert_eq!(result["final_message"]["mid"], final_entry["mid"]);
            assert_eq!(result["final_message"]["ordinal"], final_entry["ordinal"]);
            // Claude's next request and compaction read this native session file, not
            // the runner-only entry kept beside the run's terminal record.
            let native = std::fs::read_to_string(&rig.file).unwrap();
            assert!(!native.contains(result["final_message"]["mid"].as_str().unwrap()));
        }
        assert_eq!(!result["error"].is_null(), api_error, "{result}");
    }
}

/// A session as a build before provider message ids stored it: two turns, a run each.
/// The first turn's `echo` call answers; the second's is refused under
/// `--permission-mode dontAsk`, its result row marked `permissionDecision` `deny`. Each
/// answer is written as Claude Code writes it, under its `msg_…` id with its usage.
/// Returns the file's text and the two prompts.
fn pre_deploy_fixture() -> (String, Value, Value) {
    let first = says("user", "first turn");
    let second = says("user", "second turn");
    let ok_call = json!({"type":"tool_use","id":"toolu_ok","name":"echo","input":{"text":"hi"}});
    let ok_answer =
        json!({"role":"assistant","content":[{"type":"text","text":"calling"},ok_call]});
    let ok_result = json!({"role":"user","content":[
        {"type":"tool_result","tool_use_id":"toolu_ok","content":"echo: hi"}]});
    let ok_final = json!({"role":"assistant","content":[{"type":"text","text":"echoed"}]});
    let deny_call =
        json!({"type":"tool_use","id":"toolu_deny","name":"echo","input":{"text":"no"}});
    let deny_answer =
        json!({"role":"assistant","content":[{"type":"text","text":"trying"},deny_call]});
    let deny_result = json!({"role":"user","content":[
        {"type":"tool_result","tool_use_id":"toolu_deny","content":"not allowed","is_error":true}]});
    let user_row = |message: &Value, second: u8, decision: Option<Value>| {
        let mut row = json!({"type":"user",
            "timestamp":format!("2026-01-01T00:00:{second:02}.000Z"),"message":message});
        if let Some(decision) = decision {
            row["permissionDecision"] = decision;
        }
        row.to_string()
    };
    let reply = |mid: &str, text: &str, second: u8, input: u64, output: u64, request: &str| {
        let mut row: Value = serde_json::from_str(&facts_row(
            mid,
            json!([{"type":"text","text":text}]),
            second,
            "end_turn",
            input,
            output,
        ))
        .unwrap();
        row["requestRef"] = json!(request);
        row.to_string()
    };
    let text = [
        user_row(&first, 0, None),
        request("pre-1", None, 0, &[&first]),
        facts_row(
            "msg_ok",
            json!([{"type":"text","text":"calling"}]),
            1,
            "tool_use",
            10,
            2,
        ),
        facts_row("msg_ok", json!([ok_call]), 2, "tool_use", 10, 2),
        user_row(&ok_result, 3, Some(json!({"decision":"accept"}))),
        request("pre-2", Some("pre-1"), 1, &[&ok_answer, &ok_result]),
        reply("msg_ok_final", "echoed", 4, 20, 4, "pre-2"),
        user_row(&second, 5, None),
        request("pre-3", Some("pre-2"), 3, &[&ok_final, &second]),
        facts_row(
            "msg_deny",
            json!([{"type":"text","text":"trying"}]),
            6,
            "tool_use",
            30,
            6,
        ),
        facts_row("msg_deny", json!([deny_call]), 7, "tool_use", 30, 6),
        user_row(
            &deny_result,
            8,
            Some(json!({"decision":"deny","source":"config","reasonType":"rule","ruleSource":"cliArg"})),
        ),
        request("pre-4", Some("pre-3"), 5, &[&deny_answer, &deny_result]),
        reply("msg_deny_final", "refused", 9, 40, 8, "pre-4"),
    ]
    .join("\n")
        + "\n";
    (text, first, second)
}

/// Run `run_id`, ended, owns the turn `user` starts.
fn own_turn(rig: &Rig, user: &Value, run_id: &str) {
    let session = rig.runner.session(&rig.reference()).unwrap().unwrap();
    rig.runner
        .store
        .write(&rig.reference(), |tx| {
            let mid = crate::claude_code::journal::message_hash(user);
            let run: RunRecord = serde_json::from_value(json!({"run_id":run_id,
                "lineage":session.lineage, "send_id":"", "state":"completed", "start_message":mid}))
            .unwrap();
            tx.put_run_state(&run.run_id, &run)?;
            tx.bind_mid_owner(&mid, &run.run_id, None)
        })
        .unwrap();
}

/// `entry` without what a call's result row says beside the call (its finish time and
/// permission refusal), on each call of a page's tool times or a display row's parts.
fn without_result_facts(mut entry: Value) -> Value {
    let strip = |calls: Option<&mut Vec<Value>>| {
        for call in calls.into_iter().flatten().filter_map(Value::as_object_mut) {
            call.remove("finished_at");
            call.remove("unanswered");
        }
    };
    strip(entry.get_mut("tool_times").and_then(Value::as_array_mut));
    strip(
        entry
            .get_mut("row")
            .and_then(|row| row.get_mut("parts"))
            .and_then(Value::as_array_mut),
    );
    entry
}

/// Everything a reader of the session sees: its history in every form, display facts
/// included, its history version and spend, each of `runs`' spend, and the ids the
/// runner holds.
async fn everything_read(rig: &Rig, runs: &[&str]) -> Value {
    let mut spent = Vec::new();
    for run in runs {
        spent.push(rig.call("run.status", json!({"run_id": run})).await["usage"].clone());
    }
    json!({
        "read": rig.call("session.read", json!({"from_ordinal": 1, "limit": 50})).await,
        "history": rig.call("session.history", json!({"limit": 50})).await,
        "display": rig.call("session.history", json!({"form": "display", "limit": 50})).await,
        "facts": facts_page(&rig.runner, &rig.binding).await,
        "version": rig.history_version().await,
        "usage": rig.call("session.head", json!({})).await["usage"],
        "runs": spent,
        "stored": rig.runner.stored_mids(&rig.reference()).unwrap(),
    })
}

/// The upgrade of a Claude Code head that ran before deploy (as the first test head,
/// CCTEST, did): a session stored before entries were keyed by provider message id
/// holds every answer under its content hash. The first pass after the deploy keys each
/// answer by its `msg_…` id in one write. Interrupted after any step of that write, it
/// leaves every read as it was, history version and spend included. The next pass raises
/// the history version once and serves every message as before under its new id, with
/// its run, its times and its tool facts (the refused call still `denied`), no entry
/// twice and no spend counted again; a restart after it changes nothing.
#[tokio::test]
async fn a_pre_deploy_history_moves_to_provider_ids_in_one_write() {
    // It interrupts a rewrite through the runner test seam that waits for this switch.
    thalamus_harness_runner::test_seams::switch_on();
    use super::lineage::{RewriteStep, INTERRUPT_REWRITE, REWRITE_STEPS};
    let (text, first, second) = pre_deploy_fixture();
    let mut rig = Rig::named(&text, Some("pre-deploy-upgrade")).await;
    let reference = rig.reference();
    let runs = ["pre-deploy-1", "pre-deploy-2"];
    own_turn(&rig, &first, runs[0]);
    own_turn(&rig, &second, runs[1]);
    crate::claude_code::host::HASH_IDS
        .lock()
        .unwrap()
        .insert(reference.clone());
    rig.catch_up().await;
    let journal = rig.journal_entries();
    let hashed: Vec<String> = journal.iter().map(|entry| entry.hash_mid.clone()).collect();
    assert_eq!(rig.runner.stored_mids(&reference).unwrap(), hashed);
    let before = everything_read(&rig, &runs).await;
    let lineage = rig.runner.session(&reference).unwrap().unwrap().lineage;
    assert_eq!(before["usage"]["input_tokens"], 100, "{before}");
    assert_eq!(before["usage"]["output_tokens"], 20, "{before}");
    assert_eq!(before["runs"][0]["input_tokens"], 30, "{before}");
    assert_eq!(before["runs"][1]["input_tokens"], 70, "{before}");
    // The deploy, a while later: the host's file follower (`HASH_IDS` unset) keys answers
    // by provider message id from here on.
    rig._f
        .clock
        .fetch_add(60_000, std::sync::atomic::Ordering::SeqCst);
    crate::claude_code::host::HASH_IDS
        .lock()
        .unwrap()
        .remove(&reference);
    let steps = [
        RewriteStep::Moved,
        RewriteStep::Rekeyed,
        RewriteStep::Stored,
        RewriteStep::Finished,
    ];
    let reached = |step: RewriteStep| {
        REWRITE_STEPS
            .lock()
            .unwrap()
            .get(&(reference.clone(), step))
            .copied()
            .unwrap_or(0)
    };
    for (at, step) in steps.iter().enumerate() {
        // The next interruption is set before the last is lifted, so no pass of the
        // host's file follower in between finishes the write.
        {
            let mut interrupt = INTERRUPT_REWRITE.lock().unwrap();
            interrupt.insert((reference.clone(), *step));
            if at > 0 {
                interrupt.remove(&(reference.clone(), steps[at - 1]));
            }
        }
        let was = reached(*step);
        rig.catch_up().await;
        assert!(reached(*step) > was, "the write never reached {step:?}");
        assert_eq!(
            everything_read(&rig, &runs).await,
            before,
            "interrupted after {step:?}"
        );
    }
    INTERRUPT_REWRITE
        .lock()
        .unwrap()
        .remove(&(reference.clone(), RewriteStep::Finished));
    rig.catch_up().await;
    let after = everything_read(&rig, &runs).await;
    assert_eq!(
        rig.runner.session(&reference).unwrap().unwrap().lineage,
        lineage
    );
    assert_eq!(
        after["version"].as_u64(),
        Some(before["version"].as_u64().unwrap() + 1),
        "one history version raise"
    );
    let ids: Vec<String> = journal.iter().map(|entry| entry.mid.clone()).collect();
    assert_eq!(after["stored"], json!(ids));
    assert_eq!(
        ids.iter().filter(|mid| mid.starts_with("msg_")).count(),
        4,
        "{ids:?}"
    );
    assert_eq!(
        ids.iter().collect::<std::collections::BTreeSet<_>>().len(),
        ids.len(),
        "no entry twice: {ids:?}"
    );
    rig.holds_the_journal("after the upgrade").await;
    // Each message reads as it did, under its new id: its body, number, run, the time
    // it was stored, and the facts read from its own rows. While answers were keyed by
    // content hash, a call couldn't be joined to the row holding its result, so the
    // result's time and permission decision were missing; they are compared apart.
    let mut renamed = before.to_string();
    for entry in &journal {
        renamed = renamed.replace(&entry.hash_mid, &entry.mid);
    }
    let renamed: Value = serde_json::from_str(&renamed).unwrap();
    for form in ["read", "history", "display", "facts"] {
        let (now, was) = (&after[form]["messages"], &renamed[form]["messages"]);
        assert_eq!(
            now.as_array().map(Vec::len),
            was.as_array().map(Vec::len),
            "{form}"
        );
        for (now, was) in now.as_array().unwrap().iter().zip(was.as_array().unwrap()) {
            assert_eq!(
                without_result_facts(now.clone()),
                without_result_facts(was.clone()),
                "{form}"
            );
        }
    }
    assert_eq!(after["usage"], before["usage"], "no spend counted again");
    assert_eq!(after["runs"], before["runs"], "each run's spend as it was");
    // Each answer's step stays marked counted under its content-hash id as well, so a
    // message Claude Code sends again under that id counts nothing either.
    for entry in journal.iter().filter(|entry| entry.mid != entry.hash_mid) {
        let marks: Vec<String> = rig
            ._f
            .store
            .with_conn(|conn| {
                let mut query = conn.prepare(
                    "SELECT mid FROM harness_runner_usage_step WHERE session_ref=?1 AND mid IN (?2,?3) ORDER BY mid",
                )?;
                let marks = query
                    .query_map(
                        rusqlite::params![reference, entry.hash_mid, entry.mid],
                        |row| row.get(0),
                    )?
                    .collect::<rusqlite::Result<_>>()?;
                Ok(marks)
            })
            .unwrap();
        let mut both = vec![entry.hash_mid.clone(), entry.mid.clone()];
        both.sort();
        assert_eq!(marks, both, "{}", entry.mid);
    }
    // Read facts and history preserve the refusal, but neither substitutes journal
    // timestamps for tool lane times that were never recorded for these old calls.
    let tool = |form: &str, mid: &str| {
        let entry = after[form]["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["mid"] == mid)
            .unwrap_or_else(|| panic!("no {mid} in {form}"))
            .clone();
        match form {
            "facts" => entry["tool_times"][0].clone(),
            _ => entry["row"]["parts"]
                .as_array()
                .unwrap()
                .iter()
                .find(|part| part["type"] == "tool_call")
                .unwrap()
                .clone(),
        }
    };
    for form in ["facts", "display"] {
        let answered = tool(form, "msg_ok");
        assert_eq!(answered["call_key"], "msg_ok/toolu_ok", "{form}");
        assert!(answered.get("started_at").is_none(), "{form}: {answered}");
        assert!(answered.get("finished_at").is_none(), "{form}: {answered}");
        assert!(answered["unanswered"].is_null(), "{form}: {answered}");
        let refused = tool(form, "msg_deny");
        assert_eq!(refused["call_key"], "msg_deny/toolu_deny", "{form}");
        assert!(refused.get("started_at").is_none(), "{form}: {refused}");
        assert!(refused.get("finished_at").is_none(), "{form}: {refused}");
        assert_eq!(refused["unanswered"], "denied", "{form}");
    }
    // On each run's call list, a call from before calls were recorded reads as its
    // stored result gives: the answered one `succeeded`, the one its permission refused
    // `not_executed`, never refused for having no record.
    for (run, key, outcome) in [
        (runs[0], "msg_ok/toolu_ok", "succeeded"),
        (runs[1], "msg_deny/toolu_deny", "not_executed"),
    ] {
        let page = rig.call("run.tool_calls", json!({"run_id": run})).await;
        let calls = page["calls"].as_array().unwrap();
        assert_eq!(calls.len(), 1, "{page}");
        assert_eq!(calls[0]["call_key"], key, "{page}");
        assert_eq!(calls[0]["outcome"], outcome, "{page}");
    }
    // A further restart compares the runner's whole entry index with the session file
    // again, and finds nothing to change.
    rig.restart().await;
    rig.catch_up().await;
    assert_eq!(everything_read(&rig, &runs).await, after);
}

/// The upgrade to provider ids stores every message after the first answer it rekeys
/// again, each the same message as before, so each keeps what its entry recorded when it
/// was first stored. A prompt whose entry says how it was delivered keeps saying so,
/// even when nothing else holds that (a legacy queued send's `idle_start`, which only
/// its first storing records, and not the record of the message's owner).
#[tokio::test]
async fn a_prompt_the_upgrade_stores_again_keeps_how_it_was_delivered() {
    let (text, first, second) = pre_deploy_fixture();
    let rig = Rig::named(&text, Some("pre-deploy-delivered")).await;
    let reference = rig.reference();
    own_turn(&rig, &first, "pre-deploy-1");
    own_turn(&rig, &second, "pre-deploy-2");
    crate::claude_code::host::HASH_IDS
        .lock()
        .unwrap()
        .insert(reference.clone());
    rig.catch_up().await;
    let prompt = crate::claude_code::journal::message_hash(&second);
    let delivered = json!({"mode": "idle_start"});
    rig._f
        .store
        .with_conn(|c| {
            c.execute(
                "UPDATE harness_runner_entry SET delivered_as=?3 WHERE session_ref=?1 AND mid=?2",
                rusqlite::params![reference, prompt, delivered.to_string()],
            )
        })
        .unwrap();
    let delivered_as = |page: &Value| {
        page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["mid"] == prompt.as_str())
            .map(|entry| entry["delivered_as"].clone())
    };
    let read = json!({"from_ordinal": 1, "limit": 50});
    let before = rig.call("session.read", read.clone()).await;
    assert_eq!(delivered_as(&before), Some(delivered.clone()), "{before}");
    let version = rig.history_version().await;
    crate::claude_code::host::HASH_IDS
        .lock()
        .unwrap()
        .remove(&reference);
    rig.catch_up().await;
    // The upgrade's one write happened, and stored the second prompt again after the
    // first answer it rekeyed.
    assert_eq!(rig.history_version().await, version + 1);
    let after = rig.call("session.read", read).await;
    assert!(
        after["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| entry["mid"] == "msg_ok"),
        "{after}"
    );
    assert_eq!(delivered_as(&after), Some(delivered), "{after}");
}

/// Once the runner holds the message carrying a call's result, the call's record keeps
/// only that it ran, when it ended as that stored result says. A record whose outcome
/// differs from its stored result keeps its outcome: Claude Code stopped waiting for the
/// call and stored an error, and the call then succeeded. So does a record of a call that
/// may have run, whose late result may still come.
#[tokio::test]
async fn a_stored_result_tombstones_only_a_record_that_agrees_with_it() {
    use store::tool_call_records::{CallState, ToolCallRecord};
    let user = says("user", "deploy please");
    let ids = [
        "toolu_agrees",
        "toolu_differs",
        "toolu_lost",
        "toolu_no_text",
    ];
    let calls: Vec<Value> = ids
        .iter()
        .map(|id| json!({"type":"tool_use","id":id,"name":"echo","input":{}}))
        .collect();
    let answer = json!({"role":"assistant","content":calls});
    let result = json!({"role":"user","content":[
        {"type":"tool_result","tool_use_id":"toolu_agrees","content":"done"},
        {"type":"tool_result","tool_use_id":"toolu_differs","content":"stopped","is_error":true},
        {"type":"tool_result","tool_use_id":"toolu_lost","content":"stopped","is_error":true},
        {"type":"tool_result","tool_use_id":"toolu_no_text","is_error":true,
            "content":cortexkit_role_tool_provider::result::NO_MODEL_FACING_CONTENT}]});
    let text = [
        json!({"type":"user","message":user}).to_string(),
        request("calls-1", None, 0, &[&user]),
        facts_row("msg_calls", json!(calls), 1, "tool_use", 10, 2),
        json!({"type":"user","timestamp":"2026-01-01T00:00:02.000Z","message":result}).to_string(),
        request("calls-2", Some("calls-1"), 1, &[&answer, &result]),
        {
            let mut row: Value = serde_json::from_str(&facts_row(
                "msg_calls_final",
                json!([{"type":"text","text":"deployed"}]),
                3,
                "end_turn",
                20,
                4,
            ))
            .unwrap();
            row["requestRef"] = json!("calls-2");
            row.to_string()
        },
    ]
    .join("\n")
        + "\n";
    let rig = Rig::new(&text).await;
    own_fact_turn(&rig, &user);
    let reference = rig.reference();
    let succeeded = json!({"outcome": "completed", "result": "ok"});
    // Its provider reported no failure, but the model was given an error in its place.
    let no_text = json!({"outcome": "completed", "result": {"structuredContent": {"n": 1}}});
    for id in ids {
        let key = format!("msg_calls/{id}");
        let record = ToolCallRecord {
            tool_route: None,
            call_key: key.clone(),
            tool_call_id: id.into(),
            incarnation: "earlier".into(),
            provider: "aft".into(),
            tool: "echo".into(),
            schema_pin: "pin".into(),
            args_digest: "digest".into(),
            args: None,
            execution_mode: None,
            scope: "{}".into(),
            deadline_at: 1,
            state: CallState::Dispatched,
            outcome: None,
            provider_key: key.clone(),
            dispatches: 1,
            withdrawal: None,
            pre_tool: None,
        };
        assert!(rig.runner.record_tool_call(&reference, &record).unwrap());
        if id == "toolu_lost" {
            assert!(rig
                .runner
                .lose_tool_call(&reference, &key, "earlier", 1)
                .unwrap());
        } else {
            let outcome = if id == "toolu_no_text" {
                &no_text
            } else {
                &succeeded
            };
            assert!(rig
                .runner
                .settle_tool_call(&reference, &key, "earlier", 1, outcome)
                .unwrap());
        }
    }
    rig.catch_up().await;
    let state = |id: &str| {
        rig.runner
            .tool_call_record(&reference, &format!("msg_calls/{id}"))
            .unwrap()
            .map(|record| (record.state, record.outcome))
    };
    assert_eq!(state("toolu_agrees"), Some((CallState::Tombstone, None)));
    assert_eq!(state("toolu_no_text"), Some((CallState::Tombstone, None)));
    assert_eq!(
        state("toolu_differs"),
        Some((CallState::Done, Some(succeeded))),
        "the call's own outcome is kept"
    );
    assert_eq!(state("toolu_lost"), Some((CallState::Unknown, None)));
}

/// A call stopped while its provider held it keeps its record beside the error result
/// Claude Code stored when it stopped waiting, though both tell of a call that didn't
/// succeed: the record holds the provider's answer to the withdrawal, here the call's
/// late result (it ran after all), and the stored result only what the model was told.
/// `run.tool_calls` keeps listing the record's answer, and history the stored result.
#[tokio::test]
async fn a_withdrawn_calls_record_is_kept_beside_the_result_claude_code_stored() {
    use store::tool_call_records::{CallState, ToolCallRecord};
    let user = says("user", "deploy, then stop");
    let call = json!({"type":"tool_use","id":"toolu_held","name":"echo","input":{}});
    let answer = json!({"role":"assistant","content":[call]});
    let stopped = "[Request interrupted by user for tool use]";
    let result = json!({"role":"user","content":[
        {"type":"tool_result","tool_use_id":"toolu_held","content":stopped,"is_error":true}]});
    let text = [
        json!({"type":"user","message":user}).to_string(),
        request("held-1", None, 0, &[&user]),
        facts_row("msg_held", json!([call]), 1, "tool_use", 10, 2),
        json!({"type":"user","timestamp":"2026-01-01T00:00:02.000Z","message":result}).to_string(),
        request("held-2", Some("held-1"), 1, &[&answer, &result]),
    ]
    .join("\n")
        + "\n";
    let rig = Rig::new(&text).await;
    own_turn(&rig, &user, "held-run");
    let reference = rig.reference();
    let key = "msg_held/toolu_held";
    let record = ToolCallRecord {
        tool_route: None,
        call_key: key.into(),
        tool_call_id: "toolu_held".into(),
        incarnation: "earlier".into(),
        provider: "aft".into(),
        tool: "echo".into(),
        schema_pin: "pin".into(),
        args_digest: "digest".into(),
        args: None,
        execution_mode: None,
        scope: "{}".into(),
        deadline_at: 1,
        state: CallState::Dispatched,
        outcome: None,
        provider_key: key.into(),
        dispatches: 1,
        withdrawal: None,
        pre_tool: None,
    };
    assert!(rig.runner.record_tool_call(&reference, &record).unwrap());
    assert!(rig
        .runner
        .tool_call_held(&reference, key, "earlier", 1)
        .unwrap());
    let late = json!({"content": [{"type": "text", "text": "deployed after the stop"}]});
    let ran = json!({"answer": "completed", "result_retained": true, "result": late});
    assert!(rig
        .runner
        .record_withdrawal(&reference, key, "earlier", 1, &ran)
        .unwrap());
    let completed = json!({"outcome": "completed", "result": late});
    assert!(rig
        .runner
        .settle_tool_call(&reference, key, "earlier", 1, &completed)
        .unwrap());
    rig.catch_up().await;
    let record = rig
        .runner
        .tool_call_record(&reference, key)
        .unwrap()
        .unwrap();
    assert_eq!(
        (record.state, record.outcome, record.withdrawal),
        (CallState::Done, Some(completed), Some(ran.clone())),
        "the record was put away"
    );
    let page = rig
        .call("run.tool_calls", json!({"run_id": "held-run"}))
        .await;
    let calls = page["calls"].as_array().unwrap();
    assert_eq!(calls.len(), 1, "{page}");
    assert_eq!(calls[0]["call_key"], key, "{page}");
    assert_eq!(calls[0]["outcome"], "failed", "{page}");
    assert_eq!(calls[0]["result_bytes"], ran.to_string().len(), "{page}");
    let history = rig.call("session.history", json!({"limit": 50})).await;
    assert!(history.to_string().contains(stopped), "{history}");
    assert!(
        !history.to_string().contains("deployed after the stop"),
        "{history}"
    );
}

/// A cancel of the session's run, or an interrupting send, reaches the session's open
/// tool calls through its host, also when no turn runs (the module restarted since). A
/// call an earlier run of the module sent, which nothing here can stop, is answered from
/// then on that it may have run; it isn't claimed stopped.
#[tokio::test]
async fn an_interrupt_marks_an_earlier_runs_open_call_as_possibly_run() {
    use store::tool_call_records::{CallState, ToolCallRecord};
    let rig = Rig::new("").await;
    rig.host.set_tools(crate::claude_code::host::Tools {
        server: crate::claude_code::mcp::Server::new(),
        url: "http://127.0.0.1:9".into(),
        lane: crate::claude_code::mcp::ModuleLane::new(rig.runner.clone(), rig._f.ledger.clone()),
    });
    let reference = rig.reference();
    let key = "msg_held/toolu_held";
    let record = ToolCallRecord {
        tool_route: None,
        call_key: key.into(),
        tool_call_id: "toolu_held".into(),
        incarnation: "earlier".into(),
        provider: "aft".into(),
        tool: "echo".into(),
        schema_pin: "pin".into(),
        args_digest: "digest".into(),
        args: None,
        execution_mode: None,
        scope: "{}".into(),
        deadline_at: 1,
        state: CallState::Dispatched,
        outcome: None,
        provider_key: key.into(),
        dispatches: 1,
        withdrawal: None,
        pre_tool: None,
    };
    assert!(rig.runner.record_tool_call(&reference, &record).unwrap());
    assert!(rig
        .runner
        .tool_call_held(&reference, key, "earlier", 1)
        .unwrap());
    host::Host::interrupt(rig.host.as_ref(), &rig.key, &rig.handle)
        .await
        .unwrap();
    let record = rig
        .runner
        .tool_call_record(&reference, key)
        .unwrap()
        .unwrap();
    assert_eq!(record.state, CallState::Unknown, "{record:?}");
}

/// A run its host stopped at the start for want of the plan's tools ends `error` with
/// `host_relaunch_failed`, and its send goes to the host again as a new run, once: a run
/// the send started that way and that is stopped the same way ends there too, and the
/// send is never handed over a third time.
#[tokio::test]
async fn a_send_whose_run_was_stopped_at_its_start_goes_again_once() {
    use cortexkit_role_llm_runner::errors::run_error_classes::HOST_RELAUNCH_FAILED;
    let dir = tempfile::tempdir().unwrap();
    let (store, ledger) = crate::tests::open(&dir.path().join("store.db"));
    let reporting = Arc::new(ReportingHost::new(ledger.clone()));
    reporting
        .redelivers
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let runner = Runner::with_hosts(
        store.clone(),
        crate::high_water::test_handle(&store),
        ledger.clone(),
        BTreeMap::from([(
            crate::runner::host::CLAUDE_CODE.into(),
            reporting.clone() as Arc<dyn host::Host>,
        )]),
        None,
    )
    .unwrap();
    let project = dir.path().join("project");
    std::fs::create_dir_all(&project).unwrap();
    let mut binding = stand_in::owner();
    binding.identity =
        subc_protocol::BindIdentity::new(crate::runner::host::CLAUDE_CODE, "redelivered-session");
    binding.set_folder(&project);
    let reference = binding.session_ref().unwrap();
    let call = |method: &'static str, params: Value| {
        let runner = runner.clone();
        let binding = binding.clone();
        async move {
            let body = serde_json::to_vec(&json!({"method": method, "params": params})).unwrap();
            let reply = runner
                .dispatch(&binding, &body)
                .await
                .unwrap_or_else(|refusal| panic!("{method}: {refusal:?}"));
            serde_json::from_str::<Value>(&reply).unwrap()
        }
    };
    let run_of = || async {
        call("session.send_status", json!({"send_id": "s-1"})).await["run_id"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    // The host stops the run whose prompt landed as `mid` at its start, and its turn ends.
    let stopped = |mid: &'static str| {
        let runner = runner.clone();
        let reporting = reporting.clone();
        let reference = reference.clone();
        async move {
            runner
                .abort_run_start(&reference, "the process doesn't offer the plan's tools")
                .await
                .unwrap();
            reporting
                .by_prompt
                .lock()
                .unwrap()
                .insert(mid.into(), host::TurnEnding::Interrupted);
            runner.observe(&reference).await;
        }
    };
    let handed_over = |count: usize| {
        let runner = runner.clone();
        let reporting = reporting.clone();
        let reference = reference.clone();
        async move {
            for _ in 0..100 {
                if reporting.handed.lock().unwrap().len() >= count {
                    break;
                }
                runner.observe(&reference).await;
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            reporting.handed.lock().unwrap().clone()
        }
    };
    call(
        "session.send",
        json!({"prompt": "hello", "send_id": "s-1",
            "model": {"provider": "anthropic", "model": "claude-haiku-5-5"}}),
    )
    .await;
    let first = run_of().await;
    start_reported_turn(&runner, &reporting, &reference, 0, "m-1", &first).await;
    stopped("m-1").await;
    let status = call("run.status", json!({"run_id": first})).await;
    assert_eq!(status["state"], "error", "{status}");
    assert_eq!(status["error"]["class"], HOST_RELAUNCH_FAILED, "{status}");

    // The send goes again, as the start of a run of its own.
    let second = run_of().await;
    assert_ne!(second, first);
    let handed = handed_over(2).await;
    assert_eq!(handed.len(), 2, "the send was handed over again");
    assert_ne!(handed[1], handed[0]);
    let again = ledger.lock().unwrap().record(&handed[1]).unwrap().unwrap();
    assert_eq!(again.request.text, "hello");
    // The send is waiting for its new run's prompt to land.
    let live: Vec<SendRecord> = runner.store.read(&reference, |tx| tx.live_sends()).unwrap();
    let send = live
        .iter()
        .find(|send| send.run_id == second)
        .unwrap_or_else(|| panic!("{live:?}"));
    assert!(send.redelivered, "{send:?}");

    // Stopped the same way again, it ends there.
    start_reported_turn(&runner, &reporting, &reference, 1, "m-2", &second).await;
    stopped("m-2").await;
    let status = call("run.status", json!({"run_id": second})).await;
    assert_eq!(status["state"], "error", "{status}");
    assert_eq!(status["error"]["class"], HOST_RELAUNCH_FAILED, "{status}");
    assert_eq!(run_of().await, second, "the send went again a second time");
    let handed = handed_over(3).await;
    assert_eq!(handed.len(), 2, "the send was handed over a third time");
}

/// A send stored before sends recorded whether they went again reads as one that didn't,
/// and one that didn't is stored without the member.
#[test]
fn a_stored_send_without_the_redelivered_member_did_not_go_again() {
    let stored = json!({"send_id": "s-1", "lineage": "l-1", "fields": {}, "delivery": "queue",
        "run_id": "run_1", "delivery_id": "d-1", "state": "accepted", "first": true,
        "accepted_at": 1});
    let send: SendRecord = serde_json::from_value(stored.clone()).unwrap();
    assert!(!send.redelivered);
    let written = serde_json::to_value(&send).unwrap();
    assert!(written.get("redelivered").is_none(), "{written}");
    let mut again = send;
    again.redelivered = true;
    let written = serde_json::to_value(&again).unwrap();
    assert_eq!(written["redelivered"], true);
    let read: SendRecord = serde_json::from_value(written).unwrap();
    assert!(read.redelivered);
}
