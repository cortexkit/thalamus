//! A session under the scripted compaction provider on an in-memory host, for the tests
//! of a request's compaction step: the host lists rows in the shape OpenCode 2 or Pi
//! stores a coding session in, or Claude Code's host lists its session file's history in,
//! and the provider's views keep the newest of them.
use crate::RunnerAssembly;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use serde_json::{json, Value};

use thalamus_harness_archive::{DeploymentKey, SealedPart};

use super::super::closed::files::{ClosedFiles, ClosedKeys};
use super::super::stand_in::{fixture, owner, Fixture};
use super::super::test_providers::{attach_to_runner, Mc};
use super::super::{Binding, Runner};

/// The model's context window and output limit as the host reports them: large enough
/// that a 500-message window of these rows fits, so no step asks the provider for a view
/// because the request wouldn't fit, as on a long-lived session between its views.
const LIMITS: (u64, u64) = (1_000_000, 32_000);

/// A key for sealed files that every rig can read.
struct TestKeys;

#[async_trait::async_trait]
impl ClosedKeys for TestKeys {
    async fn load(&self, ring: &DeploymentKey, _every: bool) -> Result<(), String> {
        thalamus_harness_archive::add_key(ring, 1, &[7; 32], true);
        Ok(())
    }
}

/// The harness whose rows a [`Rig`]'s host lists.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Shape {
    Opencode2,
    Pi,
    ClaudeCode,
}

impl Shape {
    pub fn harness(self) -> &'static str {
        match self {
            Shape::Opencode2 => crate::runner::host::OPENCODE2,
            Shape::Pi => "pi",
            Shape::ClaudeCode => crate::runner::host::CLAUDE_CODE,
        }
    }

    /// A prompt: row `n`, written at `at` milliseconds.
    pub fn prompt(self, n: usize, at: u64) -> Vec<Value> {
        let text = prose(n, 300);
        match self {
            Shape::Opencode2 => vec![json!({"id": mid(n), "type": "user",
                "time": {"created": at}, "text": text})],
            Shape::Pi => vec![pi_row(
                n,
                at,
                json!({"role": "user", "content": [{"type": "text", "text": text}],
                    "timestamp": at}),
            )],
            Shape::ClaudeCode => vec![json!({"id": mid(n), "type": "message", "role": "user",
                "message": {"role": "user", "content": text}, "time": {"created": at}})],
        }
    }

    /// One model step from row `n` on, written at `at`: reasoning, a short text and one
    /// finished `bash` call with its output. OpenCode 2 stores it as one row with its
    /// parts joined in; Pi as the assistant row and a row for the call's result; Claude
    /// Code's history as the answer and the next request's message carrying the result.
    pub fn step(self, n: usize, at: u64) -> Vec<Value> {
        let (reasoning, text, output) =
            (prose(n + 1, 1_500), prose(n + 2, 400), prose(n + 3, 4_000));
        let command = format!("rg -n 'pattern {n}' src");
        match self {
            Shape::Opencode2 => vec![json!({"id": mid(n), "type": "assistant",
                "time": {"created": at, "completed": at + 1},
                "content": [
                    {"type": "reasoning", "text": reasoning},
                    {"type": "text", "text": text},
                    {"type": "tool", "id": format!("call_{n}"), "name": "bash",
                        "state": {"status": "completed",
                            "input": {"command": command, "description": "Search"},
                            "content": [{"type": "text", "text": output}]}},
                ],
                "tokens": {"input": 2_000, "output": 300, "reasoning": 0,
                    "cache": {"read": 120_000, "write": 1_000}}})],
            Shape::Pi => vec![
                pi_row(
                    n,
                    at,
                    json!({"role": "assistant", "stopReason": "toolUse", "timestamp": at,
                        "content": [
                            {"type": "thinking", "thinking": reasoning},
                            {"type": "text", "text": text},
                            {"type": "toolCall", "id": format!("call_{n}"), "name": "bash",
                                "arguments": {"command": command}},
                        ],
                        "usage": {"input": 2_000, "output": 300, "cacheRead": 120_000,
                            "cacheWrite": 1_000}}),
                ),
                pi_row(
                    n + 1,
                    at + 1,
                    json!({"role": "toolResult", "toolCallId": format!("call_{n}"),
                        "toolName": "bash", "content": [{"type": "text", "text": output}],
                        "isError": false, "timestamp": at + 1}),
                ),
            ],
            Shape::ClaudeCode => vec![
                json!({"id": mid(n), "type": "message", "role": "assistant",
                    "message": {"role": "assistant", "content": [
                        {"type": "thinking", "thinking": reasoning},
                        {"type": "text", "text": text},
                        {"type": "tool_use", "id": format!("toolu_{n}"), "name": "bash",
                            "input": {"command": command, "description": "Search"}},
                    ]},
                    "time": {"created": at}, "model": "claude-opus-5",
                    "usage": {"input_tokens": 2_000, "output_tokens": 300,
                        "cache_read_input_tokens": 120_000,
                        "cache_creation_input_tokens": 1_000}}),
                json!({"id": mid(n + 1), "type": "message", "role": "user",
                    "message": {"role": "user", "content": [
                        {"type": "tool_result", "tool_use_id": format!("toolu_{n}"),
                            "content": [{"type": "text", "text": output}]},
                    ]},
                    "time": {"created": at + 1}}),
            ],
        }
    }

    /// `turns` turns from row `first` on, each a prompt and `steps` model steps, written
    /// a millisecond apart starting at `at + first`.
    pub fn turns(self, first: usize, turns: usize, steps: usize, at: u64) -> Vec<Value> {
        let mut rows = Vec::new();
        for _ in 0..turns {
            let n = first + rows.len();
            rows.extend(self.prompt(n, at + n as u64));
            for _ in 0..steps {
                let n = first + rows.len();
                rows.extend(self.step(n, at + n as u64));
            }
        }
        rows
    }
}

/// Row `n`'s message id.
pub fn mid(n: usize) -> String {
    format!("msg_{n:08}")
}

/// Whether the rig indexes `row`: every OpenCode 2 fixture row, Pi journal message
/// entries, or Claude Code message rows (not its markers).
pub fn taken(shape: Shape, row: &Value) -> bool {
    match shape {
        Shape::Opencode2 => true,
        Shape::Pi => matches!(
            row["type"].as_str(),
            Some("message" | "custom_message" | "branch_summary")
        ),
        Shape::ClaudeCode => row["type"] == "message",
    }
}

/// Host row `row` as the runner's index stores it: its body, write time and role. Claude
/// Code's body is the Messages API message alone; the others' is the row itself.
pub fn indexed_body(shape: Shape, row: &Value) -> (String, u64, String) {
    match shape {
        Shape::Opencode2 => (
            row.to_string(),
            row["time"]["created"].as_u64().unwrap_or(0),
            if row["type"] == "assistant" {
                "assistant"
            } else {
                "user"
            }
            .to_owned(),
        ),
        Shape::Pi => (
            row.to_string(),
            // The time of the journal row, as Pi's codec reads it, not the message's own.
            row["timestamp"]
                .as_str()
                .and_then(|stamp| async_nats::datetime::parse_rfc3339(stamp).ok())
                .and_then(|at| u64::try_from(at.unix_timestamp_nanos() / 1_000_000).ok())
                .unwrap_or(0),
            row["message"]["role"].as_str().unwrap_or("user").to_owned(),
        ),
        Shape::ClaudeCode => (
            row["message"].to_string(),
            row["time"]["created"].as_u64().unwrap_or(0),
            row["role"].as_str().unwrap_or("user").to_owned(),
        ),
    }
}

/// A Pi journal row: row `n`, following row `n - 1`, written at `at` milliseconds past
/// the journal's first second.
pub fn pi_row(n: usize, at: u64, message: Value) -> Value {
    let (seconds, millis) = (at / 1_000, at % 1_000);
    let (hours, minutes, seconds) = (seconds / 3_600 % 24, seconds / 60 % 60, seconds % 60);
    json!({"type": "message", "id": mid(n),
        "parentId": n.checked_sub(1).map(mid),
        "timestamp": format!("2026-11-05T{hours:02}:{minutes:02}:{seconds:02}.{millis:03}Z"),
        "message": message})
}

/// `bytes` of filler prose, different for each `seed`, so no two rows are alike.
pub fn prose(seed: usize, bytes: usize) -> String {
    let words = [
        "the", "runner", "reads", "window", "after", "cut", "maps", "each", "message", "into",
        "entries", "and", "plans", "request", "from", "view", "provider", "keeps",
    ];
    let mut text = format!("[{seed}] ");
    let mut n = seed;
    while text.len() < bytes {
        text.push_str(words[n % words.len()]);
        text.push(' ');
        n = n.wrapping_mul(31).wrapping_add(7);
    }
    text.truncate(bytes);
    text
}

/// System text and tool definitions, at sizes like those a production session's
/// requests carry.
pub fn surface() -> (String, String) {
    let system = prose(7, 24_000);
    let tools: Vec<Value> = (0..40)
        .map(|n| {
            json!({"name": format!("tool_{n}"), "description": prose(n * 13, 900),
                "parameters": {"type": "object", "properties": {
                    "path": {"type": "string", "description": prose(n * 17, 120)},
                    "limit": {"type": "integer"}}}})
        })
        .collect();
    (system, serde_json::to_string(&tools).unwrap())
}

/// A session under the scripted compaction provider, on a [`WindowHost`].
pub struct Rig {
    pub shape: Shape,
    pub runner: Arc<Runner>,
    pub host: Arc<WindowHost>,
    pub key: String,
    /// The provider's binding to the session's `compaction-runner/v1` route.
    pub provider: Binding,
    /// The version of the newest view handed over.
    pub version: u64,
    /// The view version that first introduces the summary in [`Self::hand_over`].
    pub summary_since: u64,
    /// The host's clock for the next request rendered.
    pub at_ms: u64,
    /// Whether a step records the part numbers its request shows, as the runner does when
    /// its host says when the request was rendered. Off, a step renders as a build that
    /// recorded no numbers did.
    pub records: bool,
    /// The scripted provider. It keeps no calls until a test turns `unrecorded` off.
    pub mc: Arc<Mc>,
    /// Keeps the store's folder for the rig's life.
    _fixture: Arc<Fixture>,
}

impl Rig {
    /// Moves the runner's clock on by `ms`.
    pub fn advance(&self, ms: u64) {
        self._fixture.clock.fetch_add(ms, Ordering::SeqCst);
    }

    pub async fn new(shape: Shape, rows: Vec<Value>) -> Self {
        Self::with_hosts(shape, rows, &[shape]).await
    }

    pub async fn with_hosts(shape: Shape, rows: Vec<Value>, hosted: &[Shape]) -> Self {
        Self::with_hosts_and_pi_starts(shape, rows, hosted, false).await
    }

    pub async fn with_hosts_and_pi_starts(
        shape: Shape,
        rows: Vec<Value>,
        hosted: &[Shape],
        pi_starts: bool,
    ) -> Self {
        assert!(hosted.contains(&shape));
        let f = fixture();
        let owner = owner();
        f.call(
            &owner,
            "session.send",
            json!({"prompt": "hello there", "send_id": "first",
                "model": {"provider": "anthropic", "model": "claude-opus-5"}}),
        )
        .await
        .unwrap();
        let mut session = f
            .runner
            .session(&owner.session_ref().unwrap())
            .unwrap()
            .unwrap();
        let mut binding = owner;
        binding.identity.harness = shape.harness().into();
        let key = binding.session_ref().unwrap();
        session.harness = shape.harness().into();
        session.key = "window-host".into();
        session.lineage_generation = 1;
        session.lineage = crate::runner::lineage::lineage_id(&key, 1);
        session.launch.session_ref = key.clone();
        session.compaction = Some(crate::neutral::session::Item {
            provider: "magic-context".into(),
            preset: "head".into(),
            params: Default::default(),
            composition: Default::default(),
        });
        f.runner
            .store
            .write(&key, |tx| tx.put_session(&session, 1_000_000))
            .unwrap();
        let host = Arc::new(WindowHost {
            starts_sessions: shape != Shape::Pi || pi_starts,
            prefers_off_host_summarizers: shape == Shape::Pi,
            ..Default::default()
        });
        *host.rows.lock().unwrap() = rows;
        host.serves_bodies
            .store(shape == Shape::ClaudeCode, Ordering::Relaxed);
        let tick = f.clock.clone();
        let runner = Runner::with_hosts_and_clock(
            f.store.clone(),
            crate::high_water::test_handle(&f.store),
            f.ledger.clone(),
            hosted
                .iter()
                .map(|candidate| {
                    let candidate_host = if *candidate == shape {
                        host.clone()
                    } else {
                        Arc::new(WindowHost {
                            starts_sessions: *candidate != Shape::Pi || pi_starts,
                            prefers_off_host_summarizers: *candidate == Shape::Pi,
                            ..Default::default()
                        })
                    };
                    (
                        candidate.harness().to_owned(),
                        candidate_host as Arc<dyn crate::runner::host::Host>,
                    )
                })
                .collect(),
            None,
            Arc::new(move || tick.load(Ordering::SeqCst)),
        )
        .unwrap();
        let mc = Arc::new(Mc::default());
        mc.unrecorded.store(true, Ordering::Relaxed);
        attach_to_runner(&runner, &f.store, &mc);
        if shape == Shape::ClaudeCode {
            runner
                .store
                .install_test_reader(&key, Arc::new(NoJournalHostFacts));
        }
        let mut provider = binding;
        provider.role_versions = Some(BTreeMap::from([(
            "compaction-runner".to_owned(),
            "v1".to_owned(),
        )]));
        provider.principal = Some(subc_protocol::Principal::Reserved {
            module_id: "magic-context".into(),
        });
        Self {
            shape,
            runner,
            host,
            key,
            provider,
            version: 0,
            summary_since: 1,
            at_ms: 10_000_000,
            records: true,
            mc,
            _fixture: Arc::new(f),
        }
    }

    /// Another session on the same runner and stand-in history, sharing module-wide
    /// limits rather than creating a new runner with independent slots.
    pub fn sibling(&self, id: &str) -> Self {
        let mut provider = self.provider.clone();
        provider.identity.session = id.into();
        let key = provider.session_ref().unwrap();
        let mut session = self.runner.session(&self.key).unwrap().unwrap();
        session.session = id.into();
        session.lineage = crate::runner::lineage::lineage_id(&key, session.lineage_generation);
        session.launch.session_ref = key.clone();
        self.runner
            .store
            .write(&key, |tx| tx.put_session(&session, 1_000_000))
            .unwrap();
        self.compaction()
            .sessions
            .store_for_test()
            .put(&key, &self.stored())
            .unwrap();
        Self {
            shape: self.shape,
            runner: self.runner.clone(),
            host: self.host.clone(),
            key,
            provider,
            version: self.version,
            summary_since: self.summary_since,
            at_ms: self.at_ms,
            records: self.records,
            mc: self.mc.clone(),
            _fixture: self._fixture.clone(),
        }
    }

    /// The session's compaction state.
    pub fn compaction(&self) -> Arc<crate::runner::Compacting> {
        self.runner.compaction().unwrap()
    }

    /// Start a new runner on the rig's store, host and provider, as a module restart
    /// does, and use it from here on. The old runner's work in the background is left
    /// as it stands.
    pub fn restart(&mut self) {
        let tick = self._fixture.clock.clone();
        let runner = Runner::with_hosts_and_clock(
            self._fixture.store.clone(),
            crate::high_water::test_handle(&self._fixture.store),
            self._fixture.ledger.clone(),
            BTreeMap::from([(
                self.shape.harness().to_owned(),
                self.host.clone() as Arc<dyn crate::runner::host::Host>,
            )]),
            None,
            Arc::new(move || tick.load(Ordering::SeqCst)),
        )
        .unwrap();
        attach_to_runner(&runner, &self._fixture.store, &self.mc);
        if self.shape == Shape::ClaudeCode {
            runner
                .store
                .install_test_reader(&self.key, Arc::new(NoJournalHostFacts));
        }
        self.runner = runner;
    }

    pub fn copy_store(&self, path: &std::path::Path) {
        // A standalone rollback writer needs its own store lease, not the live rig's.
        let source = self._fixture._dir.path().join("store.db");
        rusqlite::Connection::open(source)
            .unwrap()
            .execute("VACUUM INTO ?1", [path.to_str().unwrap()])
            .unwrap();
    }

    /// Set up the session before handing over its window. Should the step ask the
    /// provider for a view for any cause, answer with an edit-less view. Clear the
    /// scripted answer afterwards, so later steps measure only the window explicitly
    /// handed over.
    pub async fn set_up(&mut self, system: &str, tools: &str) -> crate::neutral::session::StepPlan {
        self.version += 1;
        self.summary_since = self.version + 1;
        let view = cortexkit_role_compaction::view::View::seal(self.version, Vec::new());
        *self.mc.ride_view.lock().unwrap() = Some(serde_json::to_value(view).unwrap());
        let plan = self.step(system, tools).await;
        *self.mc.ride_view.lock().unwrap() = None;
        plan
    }

    /// The pass that sends the provider its notices and asks the host for a due marker,
    /// awaited instead of running beside the step that wakes it.
    pub async fn notice_pass(&self) {
        self.runner
            .compaction_notice_pass(&self.key, true)
            .await
            .unwrap();
    }

    /// Hand over the provider's next view: a summary at the start and a cut that keeps
    /// the newest `kept` rows. The next step applies it.
    pub async fn hand_over(&mut self, kept: usize) {
        use cortexkit_role_compaction::read::Role;
        use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
        self.version += 1;
        let through = {
            let rows = self.host.rows.lock().unwrap();
            rows[rows.len() - kept - 1]["id"]
                .as_str()
                .unwrap()
                .to_owned()
        };
        let view = View::seal(
            self.version,
            vec![
                Edit::new(
                    self.summary_since,
                    EditOp::Insert {
                        at: InsertAt::Start,
                        message: InsertedMessage::new("head", Role::User, vec!["summary".into()]),
                    },
                ),
                Edit::new(self.version, EditOp::Cut { through }),
            ],
        );
        let answer = self
            .runner
            .compaction_serve(
                &self.provider,
                cortexkit_role_compaction::ops::SESSION_APPLY_VIEW,
                json!({"view": view}),
            )
            .await
            .unwrap_or_else(|refusal| panic!("apply_view refused: {refusal:?}"));
        assert_eq!(answer["answer"], "accepted", "{answer}");
    }

    /// One model step, with the system text and tools given.
    pub async fn step(&mut self, system: &str, tools: &str) -> crate::neutral::session::StepPlan {
        self.try_step(system, tools)
            .await
            .unwrap()
            .expect("the session's plan names a compaction provider")
    }

    /// Run a step, returning a refusal instead of panicking on it.
    pub async fn try_step(
        &mut self,
        system: &str,
        tools: &str,
    ) -> Result<Option<crate::neutral::session::StepPlan>, crate::runner::Refusal> {
        self.at_ms += 1_000;
        let surface =
            crate::runner::store::transcript::digest(&json!({"system": system, "tools": tools}));
        let rendered_at = self.records.then_some(self.at_ms);
        let tools: Value = serde_json::from_str(tools).expect("tool records are JSON");
        self.runner
            .compaction_step(
                &self.key,
                &surface,
                Some((system, &tools)),
                rendered_at,
                None,
            )
            .await
    }

    /// Leave the provider's first view of a session moved here from another host where
    /// the module's `install-moved-view` command leaves it: a summary at the start and a
    /// cut through row `through`, with the numbering `checkpoint` the provider gave the
    /// moved history. The next step installs it.
    pub fn move_in(&mut self, through: usize, checkpoint: u64) {
        use cortexkit_role_compaction::read::Role;
        use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
        self.version += 1;
        let view = View::seal(
            self.version,
            vec![
                Edit::new(
                    1,
                    EditOp::Insert {
                        at: InsertAt::Start,
                        message: InsertedMessage::new("head", Role::User, vec!["summary".into()]),
                    },
                ),
                Edit::new(
                    self.version,
                    EditOp::Cut {
                        through: mid(through),
                    },
                ),
            ],
        );
        let folder = self._fixture._dir.path().join("moved-views");
        std::fs::create_dir_all(&folder).unwrap();
        let session = self.runner.session(&self.key).unwrap().unwrap().session;
        std::fs::write(
            folder.join(format!("{session}.json")),
            json!({"view": view, "tag_checkpoint": checkpoint}).to_string(),
        )
        .unwrap();
        let mc = Arc::new(Mc::default());
        mc.unrecorded.store(true, Ordering::Relaxed);
        super::super::test_providers::attach_with_moved_views(
            &self.runner,
            &self._fixture.store,
            &mc,
            Some(folder),
        );
        self.mc = mc;
    }

    /// Add a prompt to the host's transcript, written after the latest request.
    pub fn prompt(&self) {
        let n = self.next();
        let rows = self.shape.prompt(n, self.at_ms + 1);
        self.host.rows.lock().unwrap().extend(rows);
    }

    /// Add a model step's rows to the host's transcript, written after the latest
    /// request, as its reply.
    pub fn reply(&self) {
        let n = self.next();
        let rows = self.shape.step(n, self.at_ms + 1);
        self.host.rows.lock().unwrap().extend(rows);
    }

    /// Add `row` to the host's transcript.
    pub fn push(&self, row: Value) {
        self.host.rows.lock().unwrap().push(row);
    }

    /// The number the next row gets.
    pub fn next(&self) -> usize {
        self.host.rows.lock().unwrap().len()
    }

    /// The store's write-ahead log.
    pub fn wal(&self) -> std::path::PathBuf {
        self._fixture._dir.path().join("store.db-wal")
    }

    /// The session's compaction state as stored.
    pub fn stored(&self) -> crate::neutral::store::Stored {
        crate::neutral::store::CompactionStore::open(self._fixture.store.clone())
            .unwrap()
            .load(&self.key)
            .unwrap()
    }

    /// Every part number recorded for the session: `(number, since_ms, mid, part)`.
    pub fn numbers(&self) -> Vec<(i64, i64, String, String)> {
        self._fixture
            .store
            .with_read(|conn| {
                conn.prepare(
                    "SELECT number, since_ms, mid, part FROM runner_part_number \
                     WHERE session_ref=?1 ORDER BY number, since_ms",
                )?
                .query_map([&self.key], |row| {
                    Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
                })?
                .collect()
            })
            .unwrap()
    }

    /// Record that send `send_id` rode the result of the call row `n` made, as the
    /// runner records a tool-result send once it lands.
    pub fn land_send(&self, send_id: &str, n: usize) {
        let session = self.runner.session(&self.key).unwrap().unwrap();
        let call_key = match self.shape {
            Shape::Opencode2 => format!("{}/call_{n}", mid(n)),
            Shape::Pi => format!("call_{n}"),
            Shape::ClaudeCode => {
                crate::neutral::claude_code::call_key(&mid(n), &format!("toolu_{n}"))
            }
        };
        let send = json!({
            "send_id": send_id, "lineage": session.lineage, "fields": {},
            "delivery": "tool_result",
            "ordered": {"modes": [], "sender": "magic-context", "dedupe_key": null,
                "expires_at_ms": null, "landed_as": null,
                "tool_result": {"mid": mid(n), "part": 0, "call_key": call_key,
                    "rendered": format!("note {send_id}"), "entry_mid": format!("entry_{send_id}"),
                    "entry": "{}", "at": self.at_ms}},
            "run_id": "run", "delivery_id": format!("delivery_{send_id}"),
            "state": "accepted", "first": false, "accepted_at": self.at_ms,
        });
        self.runner
            .store
            .write(&self.key, |tx| tx.put_send(send_id, &send))
            .unwrap();
    }

    /// Copy the chat's closed messages into sealed files under `folder`, as the runner does
    /// for an agent's chat, and answer the part that names them.
    pub async fn seal(&self, folder: &std::path::Path) -> SealedPart {
        self.rewrite(|session| {
            session.owner.principal = subc_protocol::Principal::Reserved {
                module_id: "prefrontal".into(),
            };
            session.launch.agent = Some("synthetic-agent".into());
        });
        self.runner
            .set_closed_files(ClosedFiles::new(folder, Arc::new(TestKeys)));
        self.runner.queue_sealing(&self.key, true);
        tokio::time::timeout(std::time::Duration::from_secs(60), async {
            while !self.runner.seals.idle() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the sealing ends");
        assert_eq!(self.runner.seals.refused(&self.key), None);
        let closed = self
            .runner
            .store
            .read(&self.key, |tx| tx.closed_session())
            .unwrap()
            .expect("the chat has a sealed part");
        closed.part.reference.unwrap()
    }

    /// Make the messages `mids` ones a restart left behind, which the index doesn't take in.
    pub fn leave_behind(&self, mids: impl IntoIterator<Item = String>) {
        self.rewrite(|session| session.excluded_message_ids.extend(mids));
    }

    /// Give this chat the sealed `part` under `folder` that holds its messages from before it
    /// changed its harness.
    pub fn take_sealed(&self, folder: &std::path::Path, part: &SealedPart) {
        let through = &part.through;
        self.runner
            .store
            .write(&self.key, |tx| {
                tx.start_closed_part(
                    "own-part",
                    through.ordinal + 1,
                    through.tag_checkpoint,
                    std::slice::from_ref(part),
                    1,
                )
            })
            .unwrap();
        self.runner
            .set_closed_files(ClosedFiles::new(folder, Arc::new(TestKeys)));
    }

    /// Change the session's record as `change` says, as the runner writes it.
    pub fn rewrite(&self, change: impl FnOnce(&mut crate::runner::SessionRecord)) {
        let mut session = self.runner.session(&self.key).unwrap().unwrap();
        change(&mut session);
        self.runner
            .store
            .write(&self.key, |tx| tx.put_session(&session, 1_000_000))
            .unwrap();
    }

    /// Take the host's messages into the runner's index, each under the ordinal the
    /// session's mapping gives it, as the runner's intake does for a real host, with its
    /// body ([`indexed_body`]); messages already taken in are left as they are. The index
    /// counts each message's numbered parts from that body, as the intake does, and the
    /// fill of old part numbers reads it back. The first call moves the session to a
    /// history line of its own, which then holds only these messages.
    pub fn index(&self) {
        self.index_with(&[]);
    }

    /// [`Self::index`], with an entry the host's transcript doesn't hold put in the index
    /// right after the entry of row `n`, for each `(n, origin)` of `extra`. A `runner`
    /// entry represents a send stored separately from its tool result. Each inserted
    /// entry advances the ordinals of all subsequent entries by one.
    pub fn index_with(&self, extra: &[(usize, &str)]) {
        self.index_with_digests(extra, None);
    }

    /// [`Self::index`], with each newly indexed message written by run `run_id`, as the
    /// intake records the run a reply belongs to.
    pub fn index_in_run(&self, run_id: &str) {
        self.index_with_digests(&[], Some(run_id));
    }

    /// Index with real intake digests, so the held bodies can be released and reads
    /// checked against an HTTP stand-in rather than the rig's kept fixture copies.
    pub fn index_with_host_digests(&self, extra: &[(usize, &str)]) {
        self.index_with_digests(extra, None);
    }

    fn index_with_digests(&self, extra: &[(usize, &str)], run: Option<&str>) {
        use crate::runner::store::entries::{EntryInput, SourceCheckpoint};
        const LINE: u64 = 100;
        if self
            .runner
            .session(&self.key)
            .unwrap()
            .unwrap()
            .lineage_generation
            != LINE
        {
            let key = self.key.clone();
            self.rewrite(|session| {
                session.lineage_generation = LINE;
                session.lineage = crate::runner::lineage::lineage_id(&key, LINE);
            });
        }
        let rows = self.host.rows.lock().unwrap().clone();
        let shape = self.shape;
        let profile = crate::compaction::serializer_profile(shape.harness()).unwrap();
        let session = self.runner.session(&self.key).unwrap().unwrap();
        let lineage = session.lineage;
        // OpenCode 2's intake never takes in a message a restart left behind
        // (`opencode2::driver::store_rows`); Pi's indexes the replies it excludes.
        let left_behind = match shape {
            Shape::Opencode2 => session.excluded_message_ids,
            _ => Default::default(),
        };
        self.runner
            .store
            .write(&self.key, |tx| {
                tx.create_lineage(&lineage)?;
                // Each new entry, then the entries `extra` puts after it: its id, body, write
                // time, origin and delivery. Every entry is indexed as a user message, as
                // the rig always indexed them.
                let mut written: Vec<(String, String, u64, &str, Option<String>)> = Vec::new();
                for (n, row) in rows.iter().enumerate() {
                    let id = row["id"].as_str().unwrap();
                    if !taken(shape, row)
                        || left_behind.contains(id)
                        || tx.entry_ordinal(&lineage, id)?.is_some()
                    {
                        continue;
                    }
                    let (body, at, _) = indexed_body(shape, row);
                    written.push((id.to_owned(), body, at, "host", None));
                    for (_, origin) in extra.iter().filter(|(extra_n, _)| *extra_n == n) {
                        let id = format!("thalamus-send-{n}-{}", written.len());
                        let delivered = json!({"mode": "tool_result", "call_key": format!("{}/call_{n}", mid(n))});
                        let body = json!({"id": id, "type": "user",
                            "time": {"created": at}, "text": "a send",
                            "metadata": {"cortexkit_runner_entry": true}});
                        written.push((
                            id,
                            body.to_string(),
                            at,
                            origin,
                            Some(delivered.to_string()),
                        ));
                    }
                }
                let digests: Vec<_> = written.iter().map(|(_, raw, ..)| {
                    let value: Value = serde_json::from_str(raw).unwrap();
                    crate::runner::store::harness_content::entry_digest(&value)
                }).collect();
                let inputs: Vec<EntryInput<'_>> = written
                    .iter()
                    .zip(&digests)
                    .map(|((id, raw, written_at, origin, delivered), digest)| EntryInput {
                        mid: id,
                        raw,
                        written_at: *written_at,
                        role: "user",
                        parent_mid: None,
                        origin,
                        host_semantic_digest: digest,
                        entry_digest: digest,
                        run_id: run,
                        delivered_as: delivered.as_deref(),
                        anchor_mid: None,
                        tag_rendered: false,
                    })
                    .collect();
                tx.append_entries_as(profile, &lineage, &inputs, SourceCheckpoint::default())?;
                Ok(())
            })
            .unwrap();
    }

    /// Record that module `sender`'s send delivered row `n`, a user message: the session
    /// shows it as that module's notice.
    pub fn deliver_notice(&self, sender: &str, n: usize) {
        self.deliver_with(sender, n, json!({}));
    }

    /// [`Self::deliver_notice`], with `extra`'s members added to the send's record as the
    /// runner stores them: its display marks (`{"marks": {"speaks_for": ...}}`), say.
    pub fn deliver_with(&self, sender: &str, n: usize, extra: Value) {
        self.deliver(sender, n, n, None, extra);
    }

    /// [`Self::deliver_with`] for the send with number `id` whose words were `text`: more than
    /// one send can write one message.
    pub fn deliver_text(&self, sender: &str, n: usize, id: usize, text: &str, extra: Value) {
        self.deliver(sender, n, id, Some(json!({"text": text})), extra);
    }

    pub fn deliver_steer(&self, sender: &str, n: usize, words: &str) {
        self.deliver_steer_request(sender, n, json!({"text": words}));
    }

    pub fn deliver_steer_request(&self, sender: &str, n: usize, request: Value) {
        self.deliver_steer_at(sender, n, n, request);
    }

    pub fn deliver_steer_at(&self, sender: &str, n: usize, id: usize, request: Value) {
        self.deliver(
            sender,
            n,
            id,
            Some(request),
            json!({"delivered": {"as": "step", "ref": mid(n)}}),
        );
    }

    fn deliver(&self, sender: &str, n: usize, id: usize, request: Option<Value>, extra: Value) {
        let delivery = format!("delivery_notice_{id}");
        let mut receipt = json!({"state": {"state": "landed"},
            "host_metadata": {"message_id": mid(n)}});
        if let Some(request) = request {
            receipt["request"] = request;
        }
        self._fixture
            .store
            .with_conn(|conn| {
                conn.execute(
                    "INSERT INTO harness_delivery(id,session,state,receipt,caller_namespace,caller_id) \
                     VALUES (?1,?2,'landed',?3,'rig',?1)",
                    rusqlite::params![delivery, self.key, receipt.to_string()],
                )
                .map(drop)
            })
            .unwrap();
        let session = self.runner.session(&self.key).unwrap().unwrap();
        let mut send = json!({
            "send_id": format!("notice_{id}"), "lineage": session.lineage, "fields": {},
            "delivery": "prompt",
            "ordered": {"modes": [], "sender": sender, "dedupe_key": null,
                "expires_at_ms": null, "landed_as": null, "tool_result": null},
            "run_id": "run", "delivery_id": delivery,
            "state": "accepted", "first": false, "accepted_at": self.at_ms,
        });
        send.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        self.runner
            .store
            .write(&self.key, |tx| tx.put_send(&format!("notice_{id}"), &send))
            .unwrap();
    }
}

/// The runner's size estimate decides nothing (compaction contract RD4): a first step
/// whose history the runner estimates far over the model's usable window goes out whole,
/// with no ride and no refusal, and a view handed over later applies at the next step.
#[tokio::test]
async fn an_oversize_first_step_goes_out_without_a_ride_or_refusal() {
    use cortexkit_compaction_view::render::PlanItem;

    let shape = Shape::Opencode2;
    let mut rows = shape.turns(0, 120, 8, 1_000);
    rows.extend(shape.prompt(rows.len(), 10_000));
    let expected: Vec<_> = rows
        .iter()
        .map(|row| row["id"].as_str().unwrap().to_owned())
        .collect();
    let mut rig = Rig::new(shape, rows).await;
    rig.mc.unrecorded.store(false, Ordering::Relaxed);
    let (system, tools) = surface();
    let plan = rig.set_up(&system, &tools).await;
    assert_eq!(plan.view_version, None);
    assert!(plan.rode.is_empty(), "{:?}", plan.rode);
    assert!(plan.estimate > LIMITS.0 - LIMITS.1);
    let kept: Vec<_> = plan
        .plan
        .items
        .iter()
        .filter_map(|item| match item {
            PlanItem::Entry { mid, .. } => Some(mid.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(kept, expected);
    assert_eq!(plan.plan.items.len(), expected.len());
    assert!(plan.plan.drop.is_empty());
    assert!(rig.mc.calls_to("compaction.ride").is_empty());
    assert!(rig.mc.ride_view.lock().unwrap().is_none());

    rig.hand_over(500).await;
    let window = rig.step(&system, &tools).await;
    assert_eq!(window.view_version, Some(2));
    assert!(rig.mc.calls_to("compaction.ride").is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_fitting_applied_view_is_served_while_its_provider_is_away_without_waiting() {
    use crate::neutral::provider::CallError;
    for shape in [Shape::Opencode2, Shape::Pi] {
        let mut rig = Rig::new(shape, shape.turns(0, 2, 2, 1_000)).await;
        rig.set_up("system", "[]").await;
        rig.hand_over(2).await;
        let expected = rig.step("system", "[]").await;
        rig.compaction()
            .sessions
            .setup_again(&rig.key)
            .await
            .unwrap();
        rig.mc.failures.lock().unwrap().insert(
            "compaction.setup".into(),
            CallError::Unopened {
                code: "module_warming".into(),
                detail: Value::Null,
            },
        );
        let now = tokio::time::Instant::now();
        let step = rig.step("system", "[]").await;
        assert_eq!(tokio::time::Instant::now(), now);
        assert_eq!(step.view_version, expected.view_version);
        assert_eq!(
            serde_json::to_value(step.plan).unwrap(),
            serde_json::to_value(expected.plan).unwrap()
        );
        assert!(rig.runner.step_refusal(&rig.key).is_none());
    }
}

#[tokio::test]
async fn a_claude_code_step_keeps_its_refusal_when_the_provider_is_away() {
    use crate::neutral::provider::CallError;
    for over in [false, true] {
        let shape = Shape::ClaudeCode;
        let rig = Rig::new(shape, shape.prompt(0, 1_000)).await;
        rig.mc.failures.lock().unwrap().insert(
            "compaction.setup".into(),
            CallError::Unopened {
                code: "module_warming".into(),
                detail: Value::Null,
            },
        );
        rig.mc.failures.lock().unwrap().insert(
            "compaction.ride".into(),
            CallError::Unopened {
                code: "module_warming".into(),
                detail: Value::Null,
            },
        );
        let system = if over {
            "x".repeat(4_000_000)
        } else {
            "system".into()
        };
        let error = rig
            .runner
            .compaction_step(
                &rig.key,
                "surface",
                Some((&system, &json!([]))),
                Some(100),
                None,
            )
            .await
            .unwrap_err();
        assert_eq!(error.code, "compaction_unavailable", "{error:?}");
    }
}

/// A host that renders compaction and lists the session's rows, oldest first, counting
/// what each read takes from it.
#[derive(Default)]
pub struct WindowHost {
    starts_sessions: bool,
    prefers_off_host_summarizers: bool,
    pub rows: Mutex<Vec<Value>>,
    /// Let a fixture supply the same rows to the ordinary OpenCode 2 export path.
    pub exports: std::sync::atomic::AtomicBool,
    /// The rows the last read handed out. A row unchanged since is handed out again as
    /// the same shared row, as a host that keeps its rows does (the OpenCode 2 host's
    /// kept transcript, the Pi journal reader's served rows); a changed or new one as a
    /// new one.
    shared: Mutex<std::collections::HashMap<String, crate::runner::store::harness_content::Row>>,
    /// Reads of the whole transcript (listed from its first row).
    pub whole_reads: AtomicUsize,
    /// Rows every transcript read listed, together.
    pub listed: AtomicUsize,
    /// Messages read one at a time.
    pub messages: AtomicUsize,
    /// Whether [`crate::runner::host::Host::message`] serves a message's body rather than
    /// its row, as Claude Code's host serves the body a model request carried: its rows
    /// are then read only with [`crate::runner::host::Host::transcript_rows`].
    pub serves_bodies: std::sync::atomic::AtomicBool,
    /// While set, reading a message one at a time fails as a host that can't be reached
    /// fails; listing the transcript still works.
    pub messages_fail: std::sync::atomic::AtomicBool,
    /// Hold point reads while a test observes simultaneous background retry attempts.
    pub message_gate: Mutex<Option<Arc<tokio::sync::Semaphore>>>,
    pub messages_in_flight: AtomicUsize,
    pub most_messages_in_flight: AtomicUsize,
    /// How many marker ids this host has minted: ids are numbered, so two rigs that ask
    /// for markers in the same order mint the same ids and their states compare equal.
    markers_minted: AtomicUsize,
    /// Marker ids asked for, in order.
    pub marker_asks: Mutex<Vec<String>>,
    /// Marker ids checked for a failed row after a refusal, in order.
    pub marker_failure_checks: Mutex<Vec<String>>,
    /// Refused marker ids, mapped to whether the host holds a failed row under the id.
    pub marker_refusals: Mutex<std::collections::BTreeMap<String, bool>>,
    /// Whether asks not named in `marker_refusals` succeed. Off preserves the default
    /// host's refusal to write compaction markers.
    pub accepts_markers: std::sync::atomic::AtomicBool,
}

/// This fake host has no journal and writes no host parts. Bodies still come from
/// WindowHost, so a facts lookup must not change the fixture's body-read cost.
pub struct NoJournalHostFacts;

impl crate::runner::store::harness_content::HarnessContent for NoJournalHostFacts {
    fn profile(&self) -> &'static str {
        crate::compaction::ANTHROPIC_SERIALIZER_PROFILE
    }
    fn messages(&self, _: &[&str]) -> Result<std::collections::HashMap<String, Value>, String> {
        panic!("WindowHost serves the fixture's bodies")
    }
}

impl WindowHost {
    /// What reads have taken so far: whole-transcript reads, rows listed and messages
    /// read one at a time.
    pub fn reads(&self) -> (usize, usize, usize) {
        (
            self.whole_reads.load(Ordering::Relaxed),
            self.listed.load(Ordering::Relaxed),
            self.messages.load(Ordering::Relaxed),
        )
    }
}

#[async_trait::async_trait]
impl crate::runner::host::Host for WindowHost {
    async fn export(
        &self,
        _key: &str,
        session: &thalamus_harness::contract::SessionId,
        _content: Option<&crate::runner::store::harness_content::ContentLocator>,
        _newest: Option<&str>,
        mut file: crate::runner::export::ExportFile,
    ) -> Result<
        (
            crate::runner::export::ExportFile,
            crate::runner::host::HostExport,
        ),
        crate::runner::host::ExportError,
    > {
        use crate::runner::host::{ExportCount, ExportError, HostExport};

        if !self.exports.load(Ordering::Relaxed) {
            return Err(ExportError::Unsupported);
        }
        let rows = self.rows.lock().unwrap();
        let document = json!({"info": {"id": session.0}, "messages": *rows});
        file.write_all(document.to_string().as_bytes())
            .map_err(|error| ExportError::Unavailable(error.to_string()))?;
        Ok((
            file,
            HostExport {
                extension: "json",
                count: ExportCount::Messages(rows.len() as u64),
            },
        ))
    }

    fn starts_sessions(&self) -> bool {
        self.starts_sessions
    }

    fn prefers_off_host_summarizers(&self) -> bool {
        self.prefers_off_host_summarizers
    }
    fn marker_id(&self) -> String {
        let minted = self.markers_minted.fetch_add(1, Ordering::Relaxed) + 1;
        format!("marker-{minted}")
    }
    async fn place_marker(
        &self,
        _key: &str,
        _session: &thalamus_harness::contract::SessionId,
        id: &str,
    ) -> Result<(), String> {
        self.marker_asks.lock().unwrap().push(id.to_owned());
        if let Some(failed) = self.marker_refusals.lock().unwrap().get(id).copied() {
            return Err(if failed {
                "the host holds a failed marker under this id".into()
            } else {
                "the host refused this marker for another reason".into()
            });
        }
        if self.accepts_markers.load(Ordering::Relaxed) {
            Ok(())
        } else {
            Err("this host writes no compaction markers".into())
        }
    }
    async fn marker_failed(
        &self,
        _key: &str,
        _session: &thalamus_harness::contract::SessionId,
        id: &str,
    ) -> bool {
        self.marker_failure_checks
            .lock()
            .unwrap()
            .push(id.to_owned());
        self.marker_refusals
            .lock()
            .unwrap()
            .get(id)
            .copied()
            .unwrap_or(false)
    }
    fn renders_compaction(&self) -> bool {
        true
    }
    async fn transcript_after(
        &self,
        _key: &str,
        _session: &thalamus_harness::contract::SessionId,
        after: Option<&str>,
    ) -> Result<
        Option<Vec<crate::runner::store::harness_content::Row>>,
        thalamus_harness::read_surface::ReadError,
    > {
        let rows =
            crate::runner::store::harness_content::rows_after(&self.rows.lock().unwrap(), after);
        if after.is_none() {
            self.whole_reads.fetch_add(1, Ordering::Relaxed);
        }
        self.listed
            .fetch_add(rows.as_ref().map_or(0, Vec::len), Ordering::Relaxed);
        let mut shared = self.shared.lock().unwrap();
        Ok(rows.map(|rows| {
            rows.into_iter()
                .map(|row| {
                    let id = row["id"].as_str().unwrap_or_default().to_owned();
                    match shared.get(&id) {
                        Some(kept) if **kept == row => kept.clone(),
                        _ => {
                            let row = std::sync::Arc::new(row);
                            shared.insert(id, row.clone());
                            row
                        }
                    }
                })
                .collect()
        }))
    }
    async fn model_limits(
        &self,
        _key: &str,
        _session: &thalamus_harness::contract::SessionId,
        _model: &crate::management::OpenModel,
    ) -> Result<Option<(u64, Option<u64>)>, crate::Error> {
        Ok(Some((LIMITS.0, Some(LIMITS.1))))
    }
    async fn launch(
        &self,
        _key: &str,
        _launch: &crate::runner::host::Launch,
        _stamp: Option<&subc_protocol::scope::ScopeStamp>,
    ) -> Result<crate::runner::host::Launched, Value> {
        unimplemented!("a window host launches nothing")
    }
    async fn deliver(
        &self,
        _key: &str,
        _request: thalamus_harness::ledger::DeliveryRequest,
    ) -> Result<thalamus_harness::ledger::Receipt, thalamus_harness::contract::DeliverError> {
        unimplemented!("a window host takes no prompt")
    }
    async fn prepare_ids(
        &self,
        _key: &str,
        _request: thalamus_harness::ledger::DeliveryRequest,
    ) -> Result<thalamus_harness::ledger::Receipt, thalamus_harness::contract::DeliverError> {
        unimplemented!("a window host takes no prompt")
    }
    async fn interrupt(
        &self,
        _key: &str,
        _session: &thalamus_harness::contract::SessionId,
    ) -> Result<(), thalamus_harness::contract::InterruptError> {
        unimplemented!("a window host runs nothing")
    }
    async fn message(
        &self,
        _key: &str,
        _session: &thalamus_harness::contract::SessionId,
        mid: &str,
    ) -> Result<Option<Box<serde_json::value::RawValue>>, thalamus_harness::read_surface::ReadError>
    {
        self.messages.fetch_add(1, Ordering::Relaxed);
        if self.messages_fail.load(Ordering::Relaxed) {
            return Err(thalamus_harness::read_surface::ReadError::TransportUnavailable);
        }
        let gate = self.message_gate.lock().unwrap().clone();
        if let Some(gate) = gate {
            let active = self.messages_in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.most_messages_in_flight
                .fetch_max(active, Ordering::SeqCst);
            gate.acquire().await.unwrap().forget();
            self.messages_in_flight.fetch_sub(1, Ordering::SeqCst);
        }
        let bodies = self.serves_bodies.load(Ordering::Relaxed);
        Ok(self
            .rows
            .lock()
            .unwrap()
            .iter()
            .find(|row| row["id"] == mid)
            .map(|row| if bodies { &row["message"] } else { row })
            .map(|row| serde_json::value::to_raw_value(row).unwrap()))
    }
    async fn transcript_rows(
        &self,
        _key: &str,
        _session: &thalamus_harness::contract::SessionId,
        mids: &[&str],
    ) -> Result<std::collections::HashMap<String, Value>, thalamus_harness::read_surface::ReadError>
    {
        if self.messages_fail.load(Ordering::Relaxed) {
            return Err(thalamus_harness::read_surface::ReadError::TransportUnavailable);
        }
        let found: std::collections::HashMap<String, Value> = self
            .rows
            .lock()
            .unwrap()
            .iter()
            .filter(|row| mids.iter().any(|mid| row["id"] == *mid))
            .map(|row| {
                (
                    row["id"].as_str().unwrap_or_default().to_owned(),
                    row.clone(),
                )
            })
            .collect();
        self.messages.fetch_add(found.len(), Ordering::Relaxed);
        Ok(found)
    }
    async fn newest(
        &self,
        _key: &str,
        _session: &thalamus_harness::contract::SessionId,
    ) -> Result<Vec<Box<serde_json::value::RawValue>>, thalamus_harness::read_surface::ReadError>
    {
        unimplemented!("compaction lists the transcript instead")
    }
    async fn state(
        &self,
        _key: &str,
        _session: &thalamus_harness::contract::SessionId,
    ) -> Result<
        (
            crate::runner::host::HostState,
            Option<thalamus_harness::read_surface::Usage>,
        ),
        thalamus_harness::read_surface::ReadError,
    > {
        // Asked only after a session's history changed (an undo), to see whether it runs:
        // a window host's session never does.
        Ok((crate::runner::host::HostState::Idle, None))
    }
    async fn delete(&self, _key: &str, _session: &thalamus_harness::contract::SessionId) -> bool {
        unimplemented!("a window host deletes nothing")
    }
    async fn stop(
        &self,
        _key: &str,
        _session: &thalamus_harness::contract::SessionId,
    ) -> Result<(), crate::Error> {
        unimplemented!("a window host stops nothing")
    }
}
