//! What each part of a Claude Code session's model step costs as its history grows, for the
//! per-step cost rule a host must pass before Prefrontal core gives its sessions a
//! compaction plan: each part's module CPU at 150,000 and 500,000 entries of history, at
//! the median and the 95th percentile, against its cost at 1,000 entries.
//!
//! Three sessions hold 1,000, 150,000 and 500,000 entries, written into their session files
//! as Claude Code 2.1.318 writes them (`claude_code::journal`), each under a compaction view
//! as Magic Context hands one over: a summary at the start and a cut keeping the newest 500
//! entries, with Claude Code's own marker for that cut in the file. No Claude Code runs:
//! each step's lines are appended to the file as Claude Code appends them, and the model and
//! the compaction provider are scripted. The sessions take their steps in turn, one step
//! each per round, so load from elsewhere on a shared machine lands on every size alike.
//!
//! Each step times its parts one at a time:
//! - the gateway's, in its order (`claude_code::gateway::tests::STEP_PARTS`): the marker
//!   restore, the hash of each message, the hash-to-entry lookup (`known_messages`), the
//!   request's preparation, the runner's `compaction_step`, `render_anthropic`, the cache
//!   markers and the splice back into the request;
//! - `ingest`, the host's pass that takes the step's new rows into the runner;
//! - `notice`, the compaction notice that pass starts, waited for;
//! - `entries_read`, the read of the new entries Magic Context makes on a notice
//!   (`session.entries` after the newest ordinal it has read, in full).
use super::*;
use crate::claude_code::gateway::tests::{self as gateway_steps, Spent, STEP_PARTS};
use crate::claude_code::gateway::{GatewaySessions, HostedSession, LaunchSecret};
use crate::claude_code::host::PAUSED_PASSES;
use crate::claude_code::journal::{marker, message_hash};
use crate::runner::test_providers::{attach_to_runner, Mc};
use cortexkit_role_compaction::read::Role;
use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
use sha2::{Digest, Sha256};
use std::fmt::Write as _;
use std::time::{Duration, Instant};

/// The history sizes measured, in entries; the first is the one the others are compared to.
const SIZES: [usize; 3] = [1_000, 150_000, 500_000];
/// The newest entries the view keeps, as Magic Context's views keep about that many.
const KEPT: usize = 500;
/// Rounds run before the measured ones, so caches and the first step under a marker don't
/// count.
const WARM_UP: usize = 4;
/// Measured steps per size, unless `THALAMUS_COST_STEPS` says otherwise.
const STEPS: usize = 100;
/// How many entries of the history written up front one journalled request line adds.
/// Claude Code journals one request per model call; the reader indexes each request line
/// against the whole history before it, so a history of 150,000 entries written a call at
/// a time takes hours to load. The step under measurement journals its own requests one
/// call at a time, as Claude Code does.
const CHUNK: usize = 10_000;
/// The text added to each prompt, tool result and final answer.
const PAD: usize = 200;
/// Whether the cost rule holds for a part: at most this many times its cost at the
/// smallest size, or under [`FLAT_US`].
const RATIO_LIMIT: f64 = 2.0;
const FLAT_US: u64 = 2_000;

/// Every part a step times, in the order it runs.
fn parts() -> Vec<&'static str> {
    let mut parts = STEP_PARTS.to_vec();
    parts.extend(["ingest", "notice", "entries_read"]);
    parts
}

/// The process's CPU time so far, every thread, user and system, in microseconds.
fn cpu_us() -> u64 {
    let at = rustix::time::clock_gettime(rustix::time::ClockId::ProcessCPUTime);
    at.tv_sec as u64 * 1_000_000 + at.tv_nsec as u64 / 1_000
}

/// The minor page faults the process has taken so far (`/proc/self/stat`'s tenth field),
/// where the system reports them: a part whose CPU grows while its work doesn't may be
/// paying for memory a part before it gave back.
fn minor_faults() -> u64 {
    std::fs::read_to_string("/proc/self/stat")
        .ok()
        .and_then(|stat| {
            // The fields after the command name, which is in parentheses and may hold spaces;
            // the first of them is the third field.
            let (_, fields) = stat.rsplit_once(')')?;
            fields.split_whitespace().nth(7)?.parse().ok()
        })
        .unwrap_or(0)
}

/// The counters the gateway's parts are measured with.
fn clocks() -> gateway_steps::Clocks<'static> {
    gateway_steps::Clocks {
        cpu_us: &cpu_us,
        minor_faults: &minor_faults,
    }
}

/// The process's resident memory now, in KiB, where the system reports it.
fn resident_kib() -> u64 {
    status_kib("VmRSS")
}

/// The most resident memory the process has had, in KiB, where the system reports it.
fn peak_resident_kib() -> u64 {
    status_kib("VmHWM")
}

/// The `/proc/self/status` field `name`, in KiB.
fn status_kib(name: &str) -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|status| {
            status
                .lines()
                .find(|line| line.starts_with(name))
                .and_then(|line| line.split_whitespace().nth(1).map(str::to_owned))
        })
        .and_then(|kib| kib.parse().ok())
        .unwrap_or(0)
}

/// The process's memory at one moment, in KiB: resident, and of that, anonymous memory
/// (the heap among it) and file-backed memory.
#[derive(Clone, Copy)]
struct Memory {
    resident_kib: u64,
    anon_kib: u64,
    file_kib: u64,
}

fn memory() -> Memory {
    Memory {
        resident_kib: resident_kib(),
        anon_kib: status_kib("RssAnon"),
        file_kib: status_kib("RssFile"),
    }
}

/// Where a session's setup left the process's memory: what it added to the resident
/// memory, anonymous and file-backed, and the estimated heap of each structure of the
/// session's journal (`claude_code::journal::heap_sizes`).
fn memory_section(
    out: &mut String,
    size: usize,
    before: Memory,
    after: Memory,
    journal: &[(&'static str, usize, usize)],
) {
    let _ = writeln!(out, "### {size} entries\n");
    let _ = writeln!(out, "| measure | before setup | after setup | added |");
    let _ = writeln!(out, "|---|---:|---:|---:|");
    for (name, from, to) in [
        ("resident (KiB)", before.resident_kib, after.resident_kib),
        ("anonymous (KiB)", before.anon_kib, after.anon_kib),
        ("file-backed (KiB)", before.file_kib, after.file_kib),
    ] {
        let _ = writeln!(
            out,
            "| {name} | {from} | {to} | {} |",
            to as i128 - from as i128
        );
    }
    let total: usize = journal.iter().map(|(_, bytes, _)| bytes).sum();
    let _ = writeln!(
        out,
        "\nThe session's journal, estimated heap bytes by structure (largest first):\n"
    );
    let _ = writeln!(out, "| structure | bytes | items |");
    let _ = writeln!(out, "|---|---:|---:|");
    for (name, bytes, items) in journal.iter().filter(|(_, bytes, _)| *bytes > 0) {
        let _ = writeln!(out, "| {name} | {bytes} | {items} |");
    }
    let _ = writeln!(out, "| total | {total} | |\n");
}

/// The timestamps a session file's lines carry: one millisecond apart, in Claude Code's
/// form (RFC 3339, milliseconds, UTC).
#[derive(Default)]
struct Stamps(u64);

impl Stamps {
    fn next(&mut self) -> String {
        self.0 += 1;
        let ms = self.0;
        format!(
            "2026-11-09T{:02}:{:02}:{:02}.{:03}Z",
            ms / 3_600_000,
            ms / 60_000 % 60,
            ms / 1_000 % 60,
            ms % 1_000
        )
    }
}

/// Turn `n`'s prompt, as its user row holds it.
fn prompt(n: usize, pad: &str) -> Value {
    json!({"role": "user", "content": format!("prompt {n} {pad}")})
}

/// The id of turn `n`'s call.
fn call_id(n: usize) -> String {
    format!("toolu_{n:08}")
}

/// The provider message id of turn `n`'s answer calling a tool (`a`) or final answer (`b`).
fn answer_id(n: usize, which: char) -> String {
    format!("msg_{n:08}{which}")
}

/// Turn `n`'s answer calling a tool.
fn calling(n: usize) -> Value {
    json!({"role": "assistant", "content": [
        {"type": "text", "text": format!("Calling for turn {n}.")},
        {"type": "tool_use", "id": call_id(n), "name": "mcp__thalamus__echo",
            "input": {"text": format!("echo {n}")}},
    ]})
}

/// The result of turn `n`'s call.
fn result(n: usize, pad: &str) -> Value {
    json!({"role": "user", "content": [{"type": "tool_result", "tool_use_id": call_id(n),
        "content": [{"type": "text", "text": format!("result {n} {pad}")}]}]})
}

/// Turn `n`'s final answer.
fn reply(n: usize, pad: &str) -> Value {
    json!({"role": "assistant", "content": [{"type": "text", "text": format!("reply {n} {pad}")}]})
}

/// A user row holding `message`.
fn user_row(uuid: &str, message: &Value, at: &str) -> String {
    json!({"parentUuid": null, "type": "user", "uuid": uuid, "timestamp": at, "message": message})
        .to_string()
}

/// The rows of answer `id`, one per content block as Claude Code writes them, naming the
/// request it answers when `request` does.
fn answer_rows(id: &str, request: Option<&str>, message: &Value, at: &str) -> Vec<String> {
    message["content"]
        .as_array()
        .unwrap()
        .iter()
        .enumerate()
        .map(|(k, block)| {
            let mut row = json!({"parentUuid": null, "type": "assistant",
                "uuid": format!("{id}-{k}"), "timestamp": at,
                "message": {"id": id, "type": "message", "role": "assistant",
                    "model": "claude-haiku-5-5", "content": [block], "stop_reason": null,
                    "usage": {"input_tokens": 4, "cache_read_input_tokens": 900,
                        "cache_creation_input_tokens": 100, "output_tokens": 50}}});
            if let Some(request) = request {
                row["requestRef"] = json!(request);
            }
            row.to_string()
        })
        .collect()
}

/// The journal line of model request `id`: the first `keep` messages of request `base`,
/// then the messages hashed `tail`.
fn request_line(id: &str, base: Option<&str>, keep: usize, tail: &[String], at: &str) -> String {
    json!({"type": "api-request", "id": id, "base": base, "keep": keep, "tail": tail,
        "timestamp": at, "params": {"max_tokens": 128_000}})
    .to_string()
}

/// A session file's history of `size` entries, written a piece at a time, in turns of four:
/// a prompt, an answer calling a tool, the call's result and a final answer. A request line
/// journals every [`CHUNK`] entries, ending on a call's result whose final answer names it,
/// and the last one ends on the last turn's result.
struct History {
    turns: usize,
    next: usize,
    /// How many entries one request line journals ([`CHUNK`] in the measurement).
    chunk: usize,
    /// The newest request line's id and how many messages that request carried.
    previous: Option<(String, usize)>,
    /// The hashes of the messages since that request.
    tail: Vec<String>,
}

impl History {
    fn new(size: usize) -> Self {
        Self::journalled_every(size, CHUNK)
    }

    /// A history of `size` entries whose request lines journal every `chunk` entries.
    fn journalled_every(size: usize, chunk: usize) -> Self {
        Self {
            turns: size / 4,
            next: 0,
            chunk,
            previous: None,
            tail: Vec::new(),
        }
    }

    /// The file's next lines: the turns through the next request line and the final
    /// answer that names it. `None` once every turn is written.
    fn piece(&mut self, pad: &str, stamps: &mut Stamps) -> Option<String> {
        if self.next == self.turns {
            return None;
        }
        let mut text = String::with_capacity(self.chunk * 600);
        let mut push = |line: &str| {
            text.push_str(line);
            text.push('\n');
        };
        loop {
            let n = self.next;
            self.next += 1;
            let asked = prompt(n, pad);
            push(&user_row(&format!("u{n}p"), &asked, &stamps.next()));
            self.tail.push(message_hash(&asked));
            let call = calling(n);
            for row in answer_rows(&answer_id(n, 'a'), None, &call, &stamps.next()) {
                push(&row);
            }
            self.tail.push(message_hash(&call));
            let returned = result(n, pad);
            push(&user_row(&format!("u{n}r"), &returned, &stamps.next()));
            self.tail.push(message_hash(&returned));
            let journalled = (4 * self.next).is_multiple_of(self.chunk) || self.next == self.turns;
            let mut request = None;
            if journalled {
                let id = format!("history-{n}");
                let (base, keep) = match &self.previous {
                    Some((base, keep)) => (Some(base.as_str()), *keep),
                    None => (None, 0),
                };
                push(&request_line(&id, base, keep, &self.tail, &stamps.next()));
                self.previous = Some((id.clone(), keep + self.tail.len()));
                self.tail.clear();
                request = Some(id);
            }
            let answered = reply(n, pad);
            for row in answer_rows(
                &answer_id(n, 'b'),
                request.as_deref(),
                &answered,
                &stamps.next(),
            ) {
                push(&row);
            }
            self.tail.push(message_hash(&answered));
            if journalled {
                return Some(text);
            }
        }
    }
}

/// Add `text`, whole lines, to the session file at `path`, as Claude Code appends to it.
fn append_text(path: &std::path::Path, text: &str) {
    use std::io::Write;
    let mut file = std::fs::OpenOptions::new().append(true).open(path).unwrap();
    file.write_all(text.as_bytes()).unwrap();
}

/// The first message Claude Code sends after compaction marker `marker`: the marker and
/// the three records Claude Code merges after it, then the prompt that followed, as one
/// user message (`claude_code::journal::marker`).
fn merged(marker: &str, prompt: &Value) -> Value {
    json!({"role": "user", "content": [
        {"type": "text", "text": format!("{marker}\n")},
        {"type": "text", "text": format!("{}\n", marker::CAVEAT)},
        {"type": "text", "text": format!("{}\n", marker::command_record(marker))},
        {"type": "text", "text": format!("{}\n", marker::COMPACTED)},
        {"type": "text", "text": prompt["content"].clone()},
    ]})
}

/// `message` as Claude Code puts it in a request: a user message holding one plain text
/// block goes as that text, and the request's last message carries the cache marker on its
/// last block.
fn as_sent(message: &Value, last: bool) -> Value {
    let mut sent = message.clone();
    if last {
        if let Some(text) = sent["content"].as_str() {
            sent["content"] = json!([{"type": "text", "text": text}]);
        }
        let blocks = sent["content"].as_array_mut().unwrap();
        let end = blocks.last_mut().unwrap();
        end["cache_control"] = json!({"type": "ephemeral"});
    }
    sent
}

/// Call `method` as `binding`, asking again while the runner answers `transient` (the
/// session changed while it waited on its host), as a caller does.
async fn call_as(rig: &Rig, binding: &Binding, method: &str, params: Value) -> Value {
    let body = serde_json::to_vec(&json!({"method": method, "params": params})).unwrap();
    for _ in 0..20 {
        match rig.runner.dispatch(binding, &body).await {
            Err(refusal) if refusal.code == "transient" => {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Ok(reply) => return serde_json::from_str(&reply).unwrap(),
            Err(refusal) => panic!("{method}: {refusal:?}"),
        }
    }
    panic!("{method} stayed transient");
}

/// Wait until no compaction notice is being prepared or sent for `session_ref`.
async fn wait_for_notices(runner: &Arc<Runner>, session_ref: &str) {
    let compaction = runner.compaction().unwrap();
    let deadline = Instant::now() + Duration::from_secs(300);
    while compaction
        .notices
        .0
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .contains_key(session_ref)
    {
        assert!(
            Instant::now() < deadline,
            "the notice for {session_ref} didn't finish"
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// One measured step: its kind (`prompt` for a request after a new prompt, `result` for
/// one after a call's result), how many messages its request carried once the marker's
/// messages were put back, and what each part cost.
struct Step {
    kind: &'static str,
    messages: usize,
    parts: Vec<(&'static str, Spent)>,
}

/// A session under measurement, with its history and where its steps stand.
struct Measured {
    size: usize,
    rig: Rig,
    provider: Binding,
    hosted: HostedSession,
    /// The compaction marker Claude Code wrote at the view's cut, as its text.
    marker: String,
    stamps: Stamps,
    pad: String,
    /// The next turn's number.
    next: usize,
    /// The messages after the marker, as the session file holds them, oldest first: the
    /// first is the marker's merged message.
    after: Vec<Value>,
    /// The newest request's id and how many messages it carried.
    request: Option<(String, usize)>,
    requests: usize,
    /// The newest entry Magic Context has read.
    read_through: u64,
    /// What setting the session up cost, for the summary.
    setup: Vec<(&'static str, String)>,
}

/// Where the process's counters stood when a part began: its minor page faults, its CPU time
/// and the wall clock. The faults are read first, outside the CPU clock's readings.
fn started() -> (u64, u64, Instant) {
    let faults = minor_faults();
    (faults, cpu_us(), Instant::now())
}

/// What a part that began at `from` ([`started`]) cost.
fn spent((faults, cpu, wall): (u64, u64, Instant)) -> Spent {
    let cpu_us = cpu_us().saturating_sub(cpu);
    let wall_us = u64::try_from(wall.elapsed().as_micros()).unwrap_or(u64::MAX);
    Spent {
        cpu_us,
        wall_us,
        minor_faults: minor_faults().saturating_sub(faults),
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| {
            u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
        })
}

/// `from` as milliseconds since then, for the setup's log.
fn ms_since(from: Instant) -> String {
    from.elapsed().as_millis().to_string()
}

/// Note one fact of a session's setup, for the summary, and log it as it comes: setting up
/// the largest session takes minutes.
fn noted(setup: &mut Vec<(&'static str, String)>, size: usize, name: &'static str, value: String) {
    eprintln!(
        "claude code step cost: entries={size} {name}={value} rss_kib={}",
        resident_kib()
    );
    setup.push((name, value));
}

impl Measured {
    /// A session of `size` entries of history under a view keeping the newest [`KEPT`], set
    /// up as Magic Context sets one up: the history taken in, Setup at the first step (with
    /// a view from a ride where the history is over the model's window), the view handed
    /// over and applied at the next step, and the marker the runner then asks the host for
    /// written into the file as Claude Code writes it.
    async fn open(size: usize, pad: &str) -> Self {
        assert!(size.is_multiple_of(4) && size > KEPT + 4, "{size} entries");
        // The cut falls on a turn's final answer, so no call is cut off from its result.
        assert_eq!((size - KEPT - 1) % 4, 3, "{size} entries");
        let cut = answer_id((size - KEPT - 1) / 4, 'b');
        let mut setup = Vec::new();
        let mut stamps = Stamps::default();
        // The history is written and taken in a piece at a time, as a session grows: the
        // host hands the runner one batch per pass, and one batch of the whole history
        // takes in 500,000 entries far more slowly than many small ones.
        let from = Instant::now();
        let mut history = History::new(size);
        let first = history.piece(pad, &mut stamps).unwrap();
        let mut bytes = first.len();
        let rig = Rig::named(&first, Some(&format!("step-cost-{size}"))).await;
        drop(first);
        rig.catch_up().await;
        while let Some(piece) = history.piece(pad, &mut stamps) {
            bytes += piece.len();
            append_text(&rig.file, &piece);
            rig.catch_up().await;
        }
        let reference = rig.reference();
        assert_eq!(
            rig.runner.stored_mids(&reference).unwrap().len(),
            size,
            "the runner holds the whole history"
        );
        noted(&mut setup, size, "file_bytes", bytes.to_string());
        noted(&mut setup, size, "history_taken_in_ms", ms_since(from));
        // The session's plan names Magic Context as its compaction provider, and it runs
        // under its owner's scope, which the provider's route is bound under.
        let mut session = rig.runner.session(&reference).unwrap().unwrap();
        session.compaction = Some(crate::neutral::session::Item {
            provider: "magic-context".into(),
            preset: "head".into(),
            params: Default::default(),
            composition: Default::default(),
        });
        session.launch.scope = Some(crate::management::SessionScope {
            owner: subc_protocol::Principal::Reserved {
                module_id: "prefrontal-core".into(),
            },
            scope_ref: "agent-scope".into(),
            epoch: 1,
            project_id: None,
        });
        rig.runner
            .store
            .write(&reference, |tx| {
                tx.put_session(&session, 1_000_000)?;
                Ok(())
            })
            .unwrap();
        let mc = Arc::new(Mc::default());
        attach_to_runner(&rig.runner, &rig._f.store, &mc);
        // From here on the host's own passes over the file wait, so none made at the
        // follower's own pace lands inside another part: each step's pass is its `ingest`.
        PAUSED_PASSES.lock().unwrap().insert(reference.clone());
        let mut provider = rig.binding.clone();
        provider.role_versions = Some(BTreeMap::from([(
            "compaction-runner".to_owned(),
            "v1".to_owned(),
        )]));
        provider.principal = Some(subc_protocol::Principal::Reserved {
            module_id: "magic-context".into(),
        });
        let view_of = |version: u64| {
            View::seal(
                version,
                vec![
                    Edit::new(
                        1,
                        EditOp::Insert {
                            at: InsertAt::Start,
                            message: InsertedMessage::new(
                                "head",
                                Role::User,
                                vec!["summary".into()],
                            ),
                        },
                    ),
                    Edit::new(
                        version,
                        EditOp::Cut {
                            through: cut.clone(),
                        },
                    ),
                ],
            )
        };
        // Setup comes with the session's first step. Over the model's window, the step first
        // asks the provider for a view, and the provider answers with this one, as Magic
        // Context does for a session too long to fit; the history of 1,000 entries fits, and
        // its first view comes in the handover after the step.
        let from = Instant::now();
        *mc.ride_view.lock().unwrap() = Some(json!(view_of(1)));
        let first = rig
            .host
            .compaction_step(
                &reference,
                now_ms(),
                crate::runner::ThinkingMode::Adaptive,
                None,
            )
            .await
            .unwrap_or_else(|code| panic!("{size} entries: Setup's step was refused: {code}"));
        assert!(first.is_some(), "{size} entries: the step has a plan");
        mc.ride_view.lock().unwrap().take();
        let rode = !mc.calls_to("compaction.ride").is_empty();
        noted(&mut setup, size, "setup_step_ms", ms_since(from));
        noted(&mut setup, size, "setup_step_rode", rode.to_string());
        let from = Instant::now();
        let version = if rode { 2 } else { 1 };
        let accepted = call_as(
            &rig,
            &provider,
            "session.apply_view",
            json!({"view": view_of(version)}),
        )
        .await;
        assert_eq!(accepted["answer"], "accepted", "{accepted}");
        rig.host
            .compaction_step(
                &reference,
                now_ms(),
                crate::runner::ThinkingMode::Adaptive,
                None,
            )
            .await
            .unwrap_or_else(|code| {
                panic!("{size} entries: the step applying the view was refused: {code}")
            });
        assert_eq!(
            rig.runner.compaction_cut(&reference).unwrap(),
            Some(cut.clone()),
            "{size} entries: the view applies"
        );
        noted(&mut setup, size, "view_applied_ms", ms_since(from));

        // The notice after the view applies asks the host for a marker at its cut. No Claude
        // Code runs to take the `/compact` line, so the marker is written here, as Claude
        // Code 2.1.318 stores it: the boundary, the marker's row and the command's records.
        let from = Instant::now();
        rig.runner.compaction_notify(&reference).await.unwrap();
        let compaction = rig.runner.compaction().unwrap();
        let asked = compaction
            .sessions
            .awaited_marker(&reference)
            .unwrap()
            .unwrap_or_else(|| panic!("{size} entries: the runner asked for no marker"));
        assert_eq!(asked.through, cut);
        let text = marker::text(&asked.id, asked.checkpoint);
        let boundary = format!("boundary-{size}");
        let says = |text: &str| json!({"role": "user", "content": text});
        rig.append(&[
            json!({"parentUuid": null, "type": "system", "subtype": "compact_boundary",
                "uuid": boundary, "timestamp": stamps.next(), "content": "Conversation compacted"})
            .to_string(),
            json!({"parentUuid": boundary, "type": "user", "uuid": format!("{boundary}-marker"),
                "timestamp": stamps.next(), "message": says(&text)})
            .to_string(),
            user_row(
                &format!("{boundary}-caveat"),
                &says(marker::CAVEAT),
                &stamps.next(),
            ),
            user_row(
                &format!("{boundary}-command"),
                &says(&marker::command_record(&text)),
                &stamps.next(),
            ),
            user_row(
                &format!("{boundary}-stdout"),
                &says(marker::COMPACTED),
                &stamps.next(),
            ),
        ]);
        PAUSED_PASSES.lock().unwrap().remove(&reference);
        rig.catch_up().await;
        PAUSED_PASSES.lock().unwrap().insert(reference.clone());
        wait_for_notices(&rig.runner, &reference).await;
        assert!(
            compaction
                .sessions
                .awaited_marker(&reference)
                .unwrap()
                .is_none(),
            "{size} entries: the runner counts the marker written"
        );
        noted(&mut setup, size, "marker_written_ms", ms_since(from));
        // A long measurement keeps no log of the provider's calls.
        mc.unrecorded
            .store(true, std::sync::atomic::Ordering::Relaxed);
        let hosted = HostedSession {
            session_ref: reference,
            launch_secret: LaunchSecret::generate(),
            image_notes: None,
            continuations_out: false,
        };
        Self {
            size,
            rig,
            provider,
            hosted,
            marker: text,
            stamps,
            pad: pad.to_owned(),
            next: size / 4,
            after: Vec::new(),
            request: None,
            requests: 0,
            read_through: size as u64,
            setup,
        }
    }

    /// One model step: the next prompt or call result appended with its request's journal
    /// line, the gateway's compaction step for that request, the answer appended, then the
    /// host's pass, the notice and Magic Context's read. With `check`, the request is also
    /// rendered through the gateway's own `compaction::messages`, which must give the body
    /// the measured parts gave.
    async fn step(&mut self, template: &Value, check: bool) -> Step {
        let n = self.next;
        let id = format!("step-{}-{}", self.size, self.requests);
        self.requests += 1;
        let after_call = self.after.last().is_some_and(|last| {
            last["content"]
                .as_array()
                .is_some_and(|blocks| blocks.iter().any(|block| block["type"] == "tool_use"))
        });
        let (kind, message, uuid) = if after_call {
            ("result", result(n, &self.pad), format!("u{n}r"))
        } else {
            ("prompt", prompt(n, &self.pad), format!("u{n}p"))
        };
        let mut lines = vec![user_row(&uuid, &message, &self.stamps.next())];
        match self.request.take() {
            // The first request after the marker: Claude Code merges the marker's records
            // and the prompt into one message, which only a blob holds as it was sent.
            None => {
                let first = merged(&self.marker, &message);
                lines.push(blob(&first));
                lines.push(request_line(
                    &id,
                    None,
                    0,
                    &[message_hash(&first)],
                    &self.stamps.next(),
                ));
                self.after.push(first);
            }
            Some((base, keep)) => {
                let answered = message_hash(self.after.last().unwrap());
                lines.push(request_line(
                    &id,
                    Some(&base),
                    keep,
                    &[answered, message_hash(&message)],
                    &self.stamps.next(),
                ));
                self.after.push(message);
            }
        }
        self.request = Some((id.clone(), self.after.len()));
        self.rig.append(&lines);

        // The request as Claude Code sends it: the messages since the marker, the first
        // still carrying it.
        let mut body = template.clone();
        let count = self.after.len();
        body["messages"] = Value::Array(
            self.after
                .iter()
                .enumerate()
                .map(|(at, message)| as_sent(message, at + 1 == count))
                .collect(),
        );
        let body = serde_json::to_vec(&body).unwrap();
        let sessions: &dyn GatewaySessions = self.rig.host.as_ref();
        let measured =
            gateway_steps::measured_compaction_step(sessions, &self.hosted, &body, &clocks())
                .await
                .unwrap_or_else(|why| {
                    panic!("{} entries: the step wasn't rendered: {why}", self.size)
                });
        if check {
            let whole = gateway_steps::compaction_step_body(sessions, &self.hosted, &body)
                .await
                .unwrap_or_else(|why| {
                    panic!("{} entries: compaction::messages refused: {why}", self.size)
                })
                .unwrap_or_else(|| {
                    panic!(
                        "{} entries: compaction::messages rendered nothing",
                        self.size
                    )
                });
            let differs = whole
                .iter()
                .zip(&measured.body)
                .position(|(a, b)| a != b)
                .or((whole.len() != measured.body.len())
                    .then_some(whole.len().min(measured.body.len())));
            assert!(
                differs.is_none(),
                "{} entries: the measured parts render another body than compaction::messages, from byte {differs:?}",
                self.size
            );
        }

        // The answer, written once its response ended.
        let (answer, mid) = if after_call {
            (reply(n, &self.pad), answer_id(n, 'b'))
        } else {
            (calling(n), answer_id(n, 'a'))
        };
        self.rig
            .append(&answer_rows(&mid, Some(&id), &answer, &self.stamps.next()));
        self.after.push(answer);
        if after_call {
            self.next += 1;
        }
        let mut parts = measured.parts;
        parts.extend(self.taken_in().await);
        Step {
            kind,
            messages: measured.messages,
            parts,
        }
    }

    /// The host's pass over what a step appended, the notice that pass starts, and Magic
    /// Context's read of the entries the notice tells it of, each timed.
    async fn taken_in(&mut self) -> Vec<(&'static str, Spent)> {
        let reference = self.hosted.session_ref.clone();
        let from = started();
        PAUSED_PASSES.lock().unwrap().remove(&reference);
        self.rig.catch_up().await;
        PAUSED_PASSES.lock().unwrap().insert(reference.clone());
        let ingest = spent(from);
        let from = started();
        wait_for_notices(&self.rig.runner, &reference).await;
        let notice = spent(from);
        let from = started();
        let page = call_as(
            &self.rig,
            &self.provider,
            "session.entries",
            json!({"select": {"by": "after", "after_ordinal": self.read_through},
                "detail": "full"}),
        )
        .await;
        let read = spent(from);
        let entries = page["entries"]
            .as_array()
            .unwrap_or_else(|| panic!("not a page of entries: {page}"));
        assert_eq!(
            entries.len(),
            2,
            "{} entries: the step's message and its answer are new: {page}",
            self.size
        );
        self.read_through = entries[1]["ordinal"].as_u64().unwrap();
        vec![
            ("ingest", ingest),
            ("notice", notice),
            ("entries_read", read),
        ]
    }
}

/// The value at quantile `q` of `values`, by nearest rank.
fn quantile(values: &[u64], q: f64) -> u64 {
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    sorted[((sorted.len() as f64 - 1.0) * q).round() as usize]
}

/// Whether the cost rule holds for `costs`, one per size, the smallest size's first: each
/// other is at most [`RATIO_LIMIT`] times the first, or under [`FLAT_US`].
fn holds(costs: &[u64]) -> bool {
    costs[1..]
        .iter()
        .all(|&cost| cost < FLAT_US || cost as f64 <= RATIO_LIMIT * costs[0] as f64)
}

/// A table of each part's median and 95th percentile at every size, with each size's
/// ratio to the first and, with `rule`, whether the cost rule holds ([`holds`]: at most
/// [`RATIO_LIMIT`] times the first size's cost, or under [`FLAT_US`]). Answers each part's
/// verdict: whether the rule holds at both percentiles.
fn table(
    out: &mut String,
    sizes: &[usize],
    parts: &[&'static str],
    values: &BTreeMap<&'static str, Vec<Vec<u64>>>,
    rule: bool,
) -> Vec<(&'static str, bool)> {
    let _ = write!(out, "| part | stat |");
    for size in sizes {
        let _ = write!(out, " {size} |");
    }
    for size in &sizes[1..] {
        let _ = write!(out, " {size} / {} |", sizes[0]);
    }
    out.push_str(if rule {
        " holds |\n|---|---|"
    } else {
        "\n|---|---|"
    });
    // A column for each size, and one for each size's ratio to the first.
    for _ in 0..sizes.len() * 2 - 1 {
        out.push_str("---:|");
    }
    out.push_str(if rule { "---|\n" } else { "\n" });
    let mut verdicts = Vec::new();
    for part in parts {
        let mut part_holds = true;
        for (stat, q) in [("p50", 0.5), ("p95", 0.95)] {
            let costs: Vec<u64> = values[part]
                .iter()
                .map(|measured| quantile(measured, q))
                .collect();
            let row_holds = holds(&costs);
            part_holds &= row_holds;
            let _ = write!(out, "| {part} | {stat} |");
            for cost in &costs {
                let _ = write!(out, " {cost} |");
            }
            for cost in &costs[1..] {
                let _ = write!(out, " {:.2} |", *cost as f64 / costs[0].max(1) as f64);
            }
            if rule {
                let _ = writeln!(out, " {} |", if row_holds { "yes" } else { "no" });
            } else {
                out.push('\n');
            }
        }
        verdicts.push((*part, part_holds));
    }
    verdicts
}

/// The module's CPU per model step of a Claude Code session, part by part, at 1,000,
/// 150,000 and 500,000 entries of history under a compaction view keeping the newest 500
/// (this module's doc says how). After [`WARM_UP`] rounds, `THALAMUS_COST_STEPS` measured
/// steps per size ([`STEPS`] by default), the sizes taking turns one step at a time. Writes
/// every step's timings and minor page faults, part by part, to `steps.jsonl`, the median and 95th percentile of each part at
/// each size with their ratios to the smallest size and the rule's verdict to
/// `summary.md`, followed by where each session's setup left the process's memory (its
/// resident memory, anonymous and file-backed, and the estimated heap of each structure
/// of the session's journal), and their checksums to `SHA256SUMS`, in the folder `THALAMUS_COST_OUT`
/// names (a folder in the system's temporary folder without it); `THALAMUS_COST_RUN`
/// labels the run, and `THALAMUS_COST_SIZES` (comma-separated, smallest first) measures
/// other sizes. Run in release mode with `--nocapture`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "a measurement: run in release mode with --nocapture; THALAMUS_COST_OUT names the folder its raw data goes to"]
async fn claude_code_step_cost_at_1k_150k_and_500k_entries() {
    // The module's warnings say why a step it refuses was refused.
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_writer(std::io::stderr)
        .try_init();
    let sizes: Vec<usize> = std::env::var("THALAMUS_COST_SIZES").map_or_else(
        |_| SIZES.to_vec(),
        |sizes| {
            sizes
                .split(',')
                .map(|size| size.trim().parse().unwrap())
                .collect()
        },
    );
    assert!(
        sizes.len() >= 2,
        "a measurement compares at least two sizes"
    );
    let steps: usize = std::env::var("THALAMUS_COST_STEPS")
        .ok()
        .and_then(|steps| steps.parse().ok())
        .unwrap_or(STEPS);
    let out = std::env::var_os("THALAMUS_COST_OUT")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| std::env::temp_dir().join("claude-code-step-cost"));
    let run = std::env::var("THALAMUS_COST_RUN").unwrap_or_else(|_| "run".to_owned());
    std::fs::create_dir_all(&out).unwrap();
    let pad = "x".repeat(PAD);
    let template = gateway_steps::captured_main_request();

    let mut sessions = Vec::with_capacity(sizes.len());
    let mut memory_report = String::new();
    for &size in &sizes {
        let from = Instant::now();
        let before = memory();
        let session = Measured::open(size, &pad).await;
        let after = memory();
        let journal = session
            .rig
            .host
            .journal_heap_sizes(&session.hosted.session_ref)
            .await;
        memory_section(&mut memory_report, size, before, after, &journal);
        eprintln!(
            "claude code step cost: entries={size} set up in {} ms {:?} rss_kib={}",
            from.elapsed().as_millis(),
            session.setup,
            resident_kib()
        );
        sessions.push(session);
    }

    let parts = parts();
    let mut named = parts.clone();
    named.push("step_total");
    let empty: BTreeMap<&'static str, Vec<Vec<u64>>> = named
        .iter()
        .map(|part| (*part, vec![Vec::new(); sizes.len()]))
        .collect();
    let (mut cpu, mut wall, mut faults) = (empty.clone(), empty.clone(), empty);
    let mut raw = String::new();
    let from = Instant::now();
    for round in 0..WARM_UP + steps {
        for (at, session) in sessions.iter_mut().enumerate() {
            let step = session.step(&template, round == 0).await;
            let ran: Vec<&str> = step.parts.iter().map(|(part, _)| *part).collect();
            assert_eq!(ran, parts);
            let total = Spent {
                cpu_us: step.parts.iter().map(|(_, spent)| spent.cpu_us).sum(),
                wall_us: step.parts.iter().map(|(_, spent)| spent.wall_us).sum(),
                minor_faults: step.parts.iter().map(|(_, spent)| spent.minor_faults).sum(),
            };
            let mut all = step.parts;
            all.push(("step_total", total));
            if round < WARM_UP {
                eprintln!(
                    "claude code step cost: entries={} warm-up round {round}: {:?}",
                    session.size,
                    all.iter()
                        .map(|(part, spent)| (*part, spent.cpu_us))
                        .collect::<Vec<_>>()
                );
            }
            let fields: serde_json::Map<String, Value> = all
                .iter()
                .map(|(part, spent)| {
                    (
                        (*part).to_owned(),
                        json!({"cpu_us": spent.cpu_us, "wall_us": spent.wall_us,
                            "minor_faults": spent.minor_faults}),
                    )
                })
                .collect();
            let _ = writeln!(
                raw,
                "{}",
                json!({"run": run, "round": round, "warm_up": round < WARM_UP,
                    "size": session.size, "kind": step.kind,
                    "request_messages": step.messages, "parts": fields})
            );
            if round >= WARM_UP {
                for (part, spent) in &all {
                    cpu.get_mut(part).unwrap()[at].push(spent.cpu_us);
                    wall.get_mut(part).unwrap()[at].push(spent.wall_us);
                    faults.get_mut(part).unwrap()[at].push(spent.minor_faults);
                }
            }
        }
        if round % 10 == 0 {
            eprintln!(
                "claude code step cost: round {round} of {} after {} s rss_kib={}",
                WARM_UP + steps,
                from.elapsed().as_secs(),
                resident_kib()
            );
        }
    }
    for session in &sessions {
        PAUSED_PASSES
            .lock()
            .unwrap()
            .remove(&session.hosted.session_ref);
    }

    let mut summary = String::new();
    let _ = writeln!(summary, "# Claude Code per-step cost: {run}\n");
    let _ = writeln!(
        summary,
        "Module CPU per model step of a Claude Code session, by part, in microseconds \
         (process CPU time, every thread). Sizes {sizes:?} entries of history under a \
         view keeping the newest {KEPT}; {WARM_UP} warm-up rounds, then {steps} measured \
         steps per size, the sizes taking turns one step at a time. History written up \
         front journals one request line per {CHUNK} entries; {PAD} bytes of text in each \
         prompt, result and final answer. {} threads available.\n",
        std::thread::available_parallelism().map_or(0, |threads| threads.get())
    );
    let _ = writeln!(
        summary,
        "The rule: at every size past the first, a part's median and 95th percentile are \
         each at most {RATIO_LIMIT:.1} times its cost at {} entries, or under {FLAT_US} us.\n",
        sizes[0]
    );
    summary.push_str("Setup:\n\n");
    for session in &sessions {
        let _ = writeln!(summary, "- {} entries: {:?}", session.size, session.setup);
    }
    summary.push_str("\n## CPU (us)\n\n");
    let verdicts = table(&mut summary, &sizes, &named, &cpu, true);
    summary.push_str("\n## Verdict\n\n");
    for (part, part_holds) in &verdicts {
        let _ = writeln!(
            summary,
            "- {part}: {}",
            if *part_holds { "passes" } else { "fails" }
        );
    }
    summary.push_str("\n## Wall time (us), for reference\n\n");
    table(&mut summary, &sizes, &named, &wall, false);
    summary.push_str("\n## Minor page faults, for reference\n\n");
    table(&mut summary, &sizes, &named, &faults, false);
    let ended = memory();
    let _ = writeln!(
        summary,
        "\n## Memory\n\nAfter the measured steps: resident {} KiB (peak {} KiB), anonymous {} KiB, \
         file-backed {} KiB. Each session's setup, in the order they were set up:\n",
        ended.resident_kib,
        peak_resident_kib(),
        ended.anon_kib,
        ended.file_kib
    );
    summary.push_str(&memory_report);
    for session in &sessions {
        let journal = session
            .rig
            .host
            .journal_heap_sizes(&session.hosted.session_ref)
            .await;
        let total: usize = journal.iter().map(|(_, bytes, _)| bytes).sum();
        let _ = writeln!(
            summary,
            "- {} entries: the journal's estimated heap after the measured steps, {total} bytes",
            session.size
        );
    }

    std::fs::write(out.join("steps.jsonl"), &raw).unwrap();
    std::fs::write(out.join("summary.md"), &summary).unwrap();
    let mut sums = String::new();
    for (name, bytes) in [("steps.jsonl", &raw), ("summary.md", &summary)] {
        let _ = writeln!(sums, "{:x}  {name}", Sha256::digest(bytes.as_bytes()));
    }
    std::fs::write(out.join("SHA256SUMS"), sums).unwrap();
    eprintln!("{summary}");
    eprintln!("claude code step cost: raw data in {}", out.display());
}

/// The pieces of a session file laid out as the measurement writes one, without a runner:
/// a history of `size` entries journalled every `chunk` entries ([`History`]), the
/// compaction marker's lines as [`Measured::open`] writes them, then `steps` model steps
/// after it as [`Measured::step`] writes them, each step's request and its answer a piece
/// of their own.
fn measured_file(size: usize, chunk: usize, steps: usize) -> Vec<String> {
    let pad = "x".repeat(PAD);
    let mut stamps = Stamps::default();
    let mut history = History::journalled_every(size, chunk);
    let mut pieces = Vec::new();
    while let Some(piece) = history.piece(&pad, &mut stamps) {
        pieces.push(piece);
    }
    let lines = |lines: Vec<String>| {
        lines
            .into_iter()
            .map(|line| line + "\n")
            .collect::<String>()
    };
    let text = marker::text("step-cost-marker", 1);
    let boundary = format!("boundary-{size}");
    let says = |text: &str| json!({"role": "user", "content": text});
    pieces.push(lines(vec![
        json!({"parentUuid": null, "type": "system", "subtype": "compact_boundary",
            "uuid": boundary, "timestamp": stamps.next(), "content": "Conversation compacted"})
        .to_string(),
        json!({"parentUuid": boundary, "type": "user", "uuid": format!("{boundary}-marker"),
            "timestamp": stamps.next(), "message": says(&text)})
        .to_string(),
        user_row(
            &format!("{boundary}-caveat"),
            &says(marker::CAVEAT),
            &stamps.next(),
        ),
        user_row(
            &format!("{boundary}-command"),
            &says(&marker::command_record(&text)),
            &stamps.next(),
        ),
        user_row(
            &format!("{boundary}-stdout"),
            &says(marker::COMPACTED),
            &stamps.next(),
        ),
    ]));
    let mut after: Vec<Value> = Vec::new();
    let mut request: Option<(String, usize)> = None;
    let mut n = size / 4;
    for step in 0..steps {
        let id = format!("step-{size}-{step}");
        let after_call = after.last().is_some_and(|last| {
            last["content"]
                .as_array()
                .is_some_and(|blocks| blocks.iter().any(|block| block["type"] == "tool_use"))
        });
        let (message, uuid) = if after_call {
            (result(n, &pad), format!("u{n}r"))
        } else {
            (prompt(n, &pad), format!("u{n}p"))
        };
        let mut asked = vec![user_row(&uuid, &message, &stamps.next())];
        match request.take() {
            None => {
                let first = merged(&text, &message);
                asked.push(blob(&first));
                asked.push(request_line(
                    &id,
                    None,
                    0,
                    &[message_hash(&first)],
                    &stamps.next(),
                ));
                after.push(first);
            }
            Some((base, keep)) => {
                let answered = message_hash(after.last().unwrap());
                asked.push(request_line(
                    &id,
                    Some(&base),
                    keep,
                    &[answered, message_hash(&message)],
                    &stamps.next(),
                ));
                after.push(message);
            }
        }
        request = Some((id.clone(), after.len()));
        pieces.push(lines(asked));
        let (answer, mid) = if after_call {
            (reply(n, &pad), answer_id(n, 'b'))
        } else {
            (calling(n), answer_id(n, 'a'))
        };
        pieces.push(lines(answer_rows(&mid, Some(&id), &answer, &stamps.next())));
        after.push(answer);
        if after_call {
            n += 1;
        }
    }
    pieces
}

/// The session files this measurement writes read alike through the journal's settled
/// indexes and by the whole-history computation they replaced
/// (`claude_code::journal::lockstep_tests`): every read the measured parts make (the
/// entries, the transcript after an entry, which entries a request's messages are, what
/// the marker cut off) compared after each piece of the file is written. The history is
/// journalled every 300 entries rather than 10,000 so that it has more than one request
/// line.
#[test]
fn the_measured_session_files_read_alike_through_the_journals_indexes() {
    use crate::claude_code::journal::lockstep_tests::Lockstep;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("session.jsonl");
    std::fs::write(&path, "").unwrap();
    let mut readers = Lockstep::new(&path, 7);
    let pieces = measured_file(1_200, 300, 8);
    for (number, piece) in pieces.iter().enumerate() {
        append_text(&path, piece);
        readers.refresh();
        readers.check(&format!("the measured session, piece {}", number + 1), 3);
    }
    assert_eq!(readers.repeated_ids, 0);
    let entries = readers.indexed.entries(true).unwrap();
    assert_eq!(
        entries.len(),
        1_200 + 2 * 8,
        "the history, and each step's message and answer"
    );
    eprintln!("{} reads compared", readers.compared);
}

/// Claude Code's gateway names each request's account before its step, so the session's
/// Setup lists `account_change` (and `cache_expired`, the gateway reporting its cache
/// touches), and a step on another account than the previous request's rides
/// `account_change`; a step on the same account doesn't. With `THALAMUS_SAMPLES_OUT` set,
/// the Setup and the ride are written there as Magic Context's reader samples.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_step_on_another_account_rides_account_change() {
    let mut stamps = Stamps::default();
    let mut history = History::journalled_every(8, 8);
    let mut text = String::new();
    while let Some(piece) = history.piece("", &mut stamps) {
        text.push_str(&piece);
    }
    let rig = Rig::named(&text, Some("account-ride")).await;
    rig.catch_up().await;
    let reference = rig.reference();
    let mut session = rig.runner.session(&reference).unwrap().unwrap();
    session.compaction = Some(crate::neutral::session::Item {
        provider: "magic-context".into(),
        preset: "head".into(),
        params: Default::default(),
        composition: Default::default(),
    });
    session.launch.scope = Some(crate::management::SessionScope {
        owner: subc_protocol::Principal::Reserved {
            module_id: "prefrontal".into(),
        },
        scope_ref: "agent-scope".into(),
        epoch: 1,
        project_id: None,
    });
    rig.runner
        .store
        .write(&reference, |tx| {
            tx.put_session(&session, 1_000_000)?;
            Ok(())
        })
        .unwrap();
    let mc = Arc::new(Mc::default());
    attach_to_runner(&rig.runner, &rig._f.store, &mc);
    let step = |account: &'static str| {
        let host = rig.host.clone();
        let reference = reference.clone();
        async move {
            host.compaction_step(
                &reference,
                now_ms(),
                crate::runner::ThinkingMode::Adaptive,
                Some(account),
            )
            .await
            .unwrap_or_else(|code| panic!("the step on {account} was refused: {code}"))
        }
    };
    step("acct-a").await;
    let setups = mc.calls_to("compaction.setup");
    assert_eq!(setups.len(), 1, "{setups:?}");
    let detects = setups[0]["params"]["detects"].clone();
    assert_eq!(
        detects.as_array().unwrap().last(),
        Some(&json!("account_change")),
        "{detects}"
    );
    assert!(
        detects
            .as_array()
            .unwrap()
            .contains(&json!("cache_expired")),
        "{detects}"
    );
    step("acct-a").await;
    assert!(
        mc.calls_to("compaction.ride").is_empty(),
        "the same account rides nothing"
    );
    step("acct-b").await;
    let rides = mc.calls_to("compaction.ride");
    assert_eq!(rides.len(), 1, "{rides:?}");
    assert_eq!(
        rides[0]["params"]["causes"],
        json!(["account_change"]),
        "{}",
        rides[0]
    );
    if let Ok(out) = std::env::var("THALAMUS_SAMPLES_OUT") {
        let out = std::path::Path::new(&out);
        std::fs::create_dir_all(out).unwrap();
        for (name, body) in [
            ("setup.json", &setups[0]["params"]),
            ("ride.json", &rides[0]["params"]),
        ] {
            std::fs::write(
                out.join(name),
                serde_json::to_string_pretty(body).unwrap() + "\n",
            )
            .unwrap();
        }
    }
}
