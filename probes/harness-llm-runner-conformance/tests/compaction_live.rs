//! The first live run of Magic Context's asynchronous compaction against the OpenCode 1
//! runner: real OpenCode 1.18.35 (each binary named in `THALAMUS_OPENCODE_BINS`), the
//! harness module under test, Magic Context's staged test build, a private daemon and
//! a private NATS bus with ck-bus. The model is a loopback fake that reports about four
//! bytes per input token. See this workspace's README for the inputs.
//!
//! It drives Setup, several tagged turns with advance notices, a fold by Magic Context's
//! historian (answered by the scripted historian in the fake model), real turns that take
//! the runner's reported usage into Magic Context's force band once the historian has
//! stored its summary, a view applied at a step boundary, a ceiling wait pushed past the
//! window with filler, one provider overflow, and a harness module restart mid-session
//! whose unpublished notice is
//! republished under the same sequence number. It reports each point of the live
//! attach checklist as passed, failed or not exercised, with the evidence the run
//! observed, into a scrubbed evidence folder (`MC_LIVE_EVIDENCE`).
//!
//! It needs Magic Context built from pinned source (`CK_MC_BIN`, checked by version and
//! schema fences), a checksummed store fixture, and a ck-bus build (see this workspace's
//! README for every input). `probes/live-mc-linux.sh` builds and runs it on Linux. It is ignored and
//! refuses to start without its inputs. It signals only processes it spawned: the bus and the
//! harness module through the identity-checked `process_identity` calls, and its daemon
//! through the daemon's own `Child` handle.
#![cfg(unix)]
#[path = "support/crash.rs"]
#[allow(dead_code)]
mod crash;
#[path = "support/mc_historian.rs"]
mod mc_historian;
#[path = "support/mc_model.rs"]
mod mc_model;
#[path = "support/mc_rig.rs"]
mod mc_rig;
#[path = "support/route.rs"]
#[allow(dead_code)]
mod route;

use cortexkit_role_llm_runner_conformance::{Reply, RunnerRoute};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

/// The fake model's window and output limit, in its own four-bytes-per-token measure.
/// Small, so a handful of filler turns reach Magic Context's thresholds while the
/// session stays far below a thousand messages.
const WINDOW: u64 = 12_000;
const OUTPUT: u64 = 1_000;
const SESSION: &str = "mc-live";
/// The subject suffixes of the runner's advance notice and Magic Context's announcement.
const ADVANCED: &str = ".thalamus-harness.compaction.advanced.v1";
const VIEW_READY: &str = ".magic-context.compaction.view_ready.v1";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Outcome {
    Passed,
    Failed,
    NotExercised,
}

#[derive(Default)]
struct Report {
    points: BTreeMap<u8, (Option<Outcome>, Vec<String>)>,
    steps: Vec<String>,
}

impl Report {
    fn note(&mut self, point: u8, evidence: impl Into<String>) {
        let evidence = evidence.into();
        eprintln!("[point {point}] {evidence}");
        self.points.entry(point).or_default().1.push(evidence);
    }
    /// Record an outcome. A failure is never overwritten by a later pass.
    fn mark(&mut self, point: u8, outcome: Outcome, evidence: impl Into<String>) {
        self.note(point, evidence);
        let entry = self.points.entry(point).or_default();
        if entry.0 != Some(Outcome::Failed) {
            entry.0 = Some(outcome);
        }
    }
    fn check(&mut self, point: u8, name: &str, passed: bool, evidence: impl Into<String>) {
        self.mark(
            point,
            if passed {
                Outcome::Passed
            } else {
                Outcome::Failed
            },
            format!("{name}={passed}: {}", evidence.into()),
        );
    }
    fn step(&mut self, text: impl Into<String>) {
        let text = text.into();
        eprintln!("[step] {text}");
        self.steps.push(text);
    }
    fn render(&self, label: &str) -> String {
        let mut out = format!("# Live compaction run: {label}\n\n## Steps\n\n");
        for step in &self.steps {
            out.push_str(&format!("- {step}\n"));
        }
        out.push_str("\n## Checklist\n\n");
        for point in 1..=10u8 {
            let (outcome, evidence) = self.points.get(&point).cloned().unwrap_or_default();
            let outcome = match outcome {
                // A checklist point lists several claims; a pass covers the claims the
                // evidence below names, and the rest are named as not exercised.
                Some(Outcome::Passed) => "passed for the evidence listed",
                Some(Outcome::Failed) => "failed",
                Some(Outcome::NotExercised) | None => "not exercised",
            };
            out.push_str(&format!("### Point {point}: {outcome}\n\n"));
            for line in evidence {
                out.push_str(&format!("- {line}\n"));
            }
            out.push('\n');
        }
        out
    }
    fn failed(&self) -> bool {
        self.points
            .values()
            .any(|(outcome, _)| *outcome == Some(Outcome::Failed))
    }
}

/// A role op's answer (the route has already removed the reply's `result`
/// envelope), or a refusal or route failure.
async fn call(route: &route::Route, method: &str, params: Value) -> Result<Value, Value> {
    match route.request(method, params).await {
        Ok(Reply::Response(value)) => Ok(value),
        Ok(Reply::Error(error)) => Err(serde_json::to_value(error).unwrap()),
        Err(failure) => Err(json!({"route_failure": failure.message})),
    }
}

fn plan(preset: Option<&str>) -> Value {
    let composition = json!({"providers": [], "step_transform_items": []});
    let mut item = json!({"provider": "magic-context", "params": {}});
    if let Some(preset) = preset {
        item["preset"] = json!(preset);
    }
    json!({
        "tool_items": [], "system_text_items": [], "step_transform_items": [],
        "composition_digest": cortexkit_role_tool_provider::catalog::composition_digest(&composition).unwrap(),
        "composition": composition,
        "compaction_item": item,
        "render_tags": true,
    })
}

/// Send one prompt and wait for its run to end. Returns the reply, every distinct
/// status seen while waiting, and the final status.
async fn turn(
    route: &route::Route,
    prompt: &str,
    send_id: &str,
    first: bool,
) -> (Result<Value, Value>, Vec<Value>, Option<Value>) {
    let mut params = json!({"prompt": prompt, "send_id": send_id});
    if first {
        params["model"] = json!({"provider": "fake", "model": "fake"});
        params["plan"] = plan(std::env::var("MC_PRESET").ok().as_deref());
    }
    let mut reply = call(route, "session.send", params.clone()).await;
    // A pending send names no run yet; the same send replayed answers with its run
    // once the host starts it.
    let replay_deadline = tokio::time::Instant::now() + Duration::from_secs(120);
    while reply
        .as_ref()
        .is_ok_and(|r| r["run_id"].is_null() && r["state"] == "pending")
        && tokio::time::Instant::now() < replay_deadline
    {
        tokio::time::sleep(Duration::from_millis(250)).await;
        reply = call(route, "session.send", params.clone()).await;
    }
    let Some(run_id) = reply.as_ref().ok().and_then(|r| r["run_id"].as_str()) else {
        eprintln!("[send] {send_id} started no run: {reply:?}");
        return (reply, vec![], None);
    };
    let run_id = run_id.to_owned();
    let mut seen: Vec<Value> = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(420);
    let mut last = None;
    while tokio::time::Instant::now() < deadline {
        if let Ok(status) = call(route, "run.status", json!({"run_id": run_id})).await {
            if seen.last() != Some(&status) {
                seen.push(status.clone());
            }
            let state = status["state"].as_str().unwrap_or_default().to_owned();
            last = Some(status);
            if !matches!(state.as_str(), "pending" | "active" | "") {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    (reply, seen, last)
}

fn state_of(status: &Option<Value>) -> String {
    status
        .as_ref()
        .and_then(|s| s["state"].as_str())
        .unwrap_or("none")
        .to_owned()
}

/// The session's head: its lineage, the first ordinal the current lineage still serves
/// (`first_ordinal`), and the cut that started it (`cut`, absent on an uncut lineage).
/// After a cut the runner drops the entries below it, so this is the only legal start
/// for a read and the authority on whether a cut happened.
async fn head(route: &route::Route) -> Result<Value, Value> {
    call(route, "session.head", json!({})).await
}

/// Every entry the session still serves, read from the lineage's first ordinal.
/// A cut drops the entries below it and a read from ordinal 0 is then refused
/// `before_lineage_start`, so the start comes from the head rather than from 0.
async fn read_all(route: &route::Route) -> Result<Value, Value> {
    let meta = head(route).await?;
    let from = meta["first_ordinal"].as_u64().unwrap_or(0);
    call(
        route,
        "session.read",
        json!({"from_ordinal": from, "limit": 1000, "lineage_id": meta["lineage_id"]}),
    )
    .await
}

/// Wait until `ready` holds, or the limit passes.
async fn until(limit: Duration, mut ready: impl FnMut() -> bool) -> bool {
    tokio::time::timeout(limit, async {
        while !ready() {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .is_ok()
}

/// Filler the probe writes itself: numbered sentences, so no other text is needed.
fn filler(turn: usize, bytes: usize) -> String {
    let mut text = format!("Turn {turn} filler for the live compaction probe. ");
    let mut n = 0;
    while text.len() < bytes {
        text.push_str(&format!("Sentence {n} of probe filler in turn {turn}. "));
        n += 1;
    }
    text
}

/// At most this many turns are sent for Magic Context's historian to fire, each carrying
/// this much filler.
const FOLD_TURNS: usize = 24;
const FOLD_FILLER: usize = 800;
/// How long the historian may take to finish once its held response is released.
const HISTORIAN_LIMIT: Duration = Duration::from_secs(120);

/// Usage between 86% and 94% of the window: Magic Context's force band, below its
/// emergency band at 95%, where its emergency behaviour would muddy the cut.
fn in_force_band(tokens: u64, window: u64) -> bool {
    (window * 86..=window * 94).contains(&(tokens * 100))
}

/// Magic Context's default execute threshold, as a percentage of the window. The rig
/// configures a lower one; usage past the default is past both.
const DEFAULT_EXECUTE_PERCENT: u64 = 65;

/// Tokens left below the target for what a turn adds besides its prompt text: the fake
/// model's short reply and the prompt's tag prefix.
const RAMP_MARGIN: u64 = 150;

/// Tokens kept between the provider request a usage turn produces and the window, for
/// error in the measured overhead.
const REQUEST_MARGIN: u64 = 300;

/// The largest gap between the request the provider measured (`last_usage`) and the
/// runner's `est_tokens`, over each notice that first carries a new reading. The
/// estimate counts message text only, so the gap is what else the request carries
/// (system text, tool definitions, framing). The largest gap is used because a notice
/// that also covers a newer prompt understates it.
fn measured_overhead(notices: &[Usage]) -> Option<u64> {
    let mut previous = None;
    let mut overhead = None;
    for notice in notices {
        if let Some(measured) = notice.measured.filter(|_| notice.measured != previous) {
            overhead = overhead.max(Some(measured.saturating_sub(notice.est_tokens)));
        }
        previous = notice.measured;
    }
    overhead
}

/// The `est_tokens` a usage turn aims for: just under 90% of the window, lowered so the
/// provider request (the estimate plus `overhead`) stays inside the window. On a
/// 12,000-token window with about 2,600 tokens of overhead that is about 75%: past the
/// execute threshold, below the force band.
fn ramp_target(window: u64, overhead: u64) -> u64 {
    (window * 90 / 100).min(
        window
            .saturating_sub(overhead)
            .saturating_sub(REQUEST_MARGIN),
    )
}

/// A prompt that takes a notice's `est_tokens` from `est` to the [`ramp_target`]. The
/// runner's estimate counts message text at four characters per token, so the filler
/// itself carries the added usage; nothing about the usage report is changed.
fn ramp_filler(turn: usize, est: u64, target: u64) -> String {
    let tokens = target.saturating_sub(est).saturating_sub(RAMP_MARGIN);
    filler(turn, (tokens * 4) as usize)
}

#[test]
fn usage_turn_passes_execute_and_keeps_the_request_inside_the_window() {
    assert!(!in_force_band(10_319, WINDOW));
    assert!(in_force_band(10_320, WINDOW));
    assert!(in_force_band(11_280, WINDOW));
    assert!(!in_force_band(11_281, WINDOW));
    // `(est_tokens, last_usage input)` from the notices of a live run, whose usage turn
    // aimed est_tokens at 88% and sent a 12,989-token request into the 12,000 window.
    let notices: Vec<Usage> = [
        (10, None),
        (18, Some(2_351)),
        (25, Some(2_351)),
        (2_201, Some(4_552)),
        (2_209, Some(4_788)),
        (2_418, Some(4_788)),
        (2_426, Some(5_025)),
    ]
    .into_iter()
    .enumerate()
    .map(|(seq, (est_tokens, measured))| Usage {
        seq: seq as u64,
        est_tokens,
        window: WINDOW,
        measured,
    })
    .collect();
    let overhead = measured_overhead(&notices).unwrap();
    assert_eq!(overhead, 5_025 - 2_426);
    assert_eq!(measured_overhead(&notices[..1]), None);
    assert_eq!(last_usage_request("5025:10:20:9"), Some(5_055));
    assert_eq!(last_usage_request("5025:0:0"), None);
    // With little overhead the target is the force band; with the run's it is lower.
    for (overhead, in_band) in [(100, true), (overhead, false)] {
        let target = ramp_target(WINDOW, overhead);
        for est in [2_000, 2_426, 6_000] {
            let added = mc_model::tokens(ramp_filler(12, est, target).len());
            // A turn that adds nothing beyond its prompt, and one that adds the margin.
            for extra in [0, RAMP_MARGIN] {
                let estimated = est + added + extra;
                assert!(
                    estimated * 100 >= WINDOW * DEFAULT_EXECUTE_PERCENT,
                    "from {est}: {estimated} is below the execute threshold"
                );
                assert!(
                    estimated + overhead < WINDOW,
                    "from {est}: a {} token request overflows",
                    estimated + overhead
                );
                assert_eq!(in_force_band(estimated, WINDOW), in_band, "from {est}");
            }
        }
    }
}

/// Every runner session record in the harness store: `(session_ref, record)`.
fn runner_sessions(rig: &mc_rig::Rig) -> Vec<(String, Value)> {
    rig.query("SELECT session_ref, record FROM harness_runner_session")
        .iter()
        .filter_map(|row| {
            Some((
                row[0].as_str()?.to_owned(),
                serde_json::from_str(row[1].as_str()?).ok()?,
            ))
        })
        .collect()
}

/// The harness's compaction state for one session.
fn compaction_state(rig: &mc_rig::Rig, session_ref: &str) -> Value {
    rig.query("SELECT session_ref, state FROM harness_compaction_state")
        .iter()
        .find(|row| row[0] == session_ref)
        .and_then(|row| serde_json::from_str(row[1].as_str()?).ok())
        .unwrap_or(Value::Null)
}

/// The applied view version for one session, as the runner's engine recorded it.
fn applied_version(rig: &mc_rig::Rig, session_ref: &str) -> Option<u64> {
    rig.query("SELECT session, version FROM runner_compaction_applied")
        .iter()
        .find(|row| row[0] == session_ref)
        .and_then(|row| row[1].as_str()?.parse().ok())
}

/// The views the runner's engine holds for one session: `(version, view)`.
fn stored_views(rig: &mc_rig::Rig, session_ref: &str) -> Vec<(u64, Value)> {
    rig.query("SELECT session, version, view FROM runner_compaction_view")
        .iter()
        .filter(|row| row[0] == session_ref)
        .filter_map(|row| {
            Some((
                row[1].as_str()?.parse().ok()?,
                serde_json::from_str(row[2].as_str()?).ok()?,
            ))
        })
        .collect()
}

struct ViewTrace {
    views: Arc<std::sync::Mutex<BTreeMap<u64, Value>>>,
    task: tokio::task::JoinHandle<()>,
}

impl ViewTrace {
    fn start(rig: Arc<mc_rig::Rig>, session_ref: String) -> Self {
        let views = Arc::new(std::sync::Mutex::new(BTreeMap::new()));
        let copy = views.clone();
        let task = tokio::spawn(async move {
            loop {
                // The engine keeps only applied and pending views. Sample during
                // turns too, before a later version can replace the pending view.
                for (version, view) in stored_views(&rig, &session_ref) {
                    if copy.lock().unwrap().insert(version, view.clone()).is_none() {
                        eprintln!("[view] {}", view_evidence(version, &view));
                    }
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        });
        Self { views, task }
    }

    fn report(&self, rig: &mc_rig::Rig, session_ref: &str, report: &mut Report) {
        let mut views = self.views.lock().unwrap();
        views.extend(stored_views(rig, session_ref));
        for (version, view) in views.iter() {
            report.note(7, view_evidence(*version, view));
        }
    }
}

impl Drop for ViewTrace {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn view_evidence(version: u64, view: &Value) -> String {
    let ranges: Vec<_> = view["ranges"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|range| json!({"from":range["from"],"to":range["to"],"kind":range["kind"]}))
        .collect();
    format!("stored view version={version} cut={} covers_through={} ranges={} baseline_coverage=unavailable (no supported external read)", view["cut"], view["covers_through"],json!(ranges))
}

fn ride_evidence(rig: &mc_rig::Rig, session_ref: &str) -> Value {
    let state: Vec<_> = rig.query("SELECT session, high_water, seq, provider, applied_version, pending_version, marker_done FROM runner_compaction_state")
        .into_iter().filter(|r| r[0] == session_ref).collect();
    let events: Vec<_> = rig
        .query("SELECT session, tokens FROM runner_compaction_event ORDER BY id")
        .into_iter()
        .filter(|r| r[0] == session_ref)
        .collect();
    json!({"harness": compaction_state(rig, session_ref), "engine_state": state, "queued_events": events})
}

/// The usage one advance notice reported: Magic Context's async lane compares
/// `est_tokens` with its thresholds as a share of `window`. `measured` is the whole
/// request of the newest response, from `last_usage` (`input:read:write:output`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Usage {
    seq: u64,
    est_tokens: u64,
    window: u64,
    measured: Option<u64>,
}

impl std::fmt::Display for Usage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "seq {} est_tokens {} of window {} ({:.2}%), last_usage request {:?}",
            self.seq,
            self.est_tokens,
            self.window,
            self.est_tokens as f64 * 100.0 / self.window.max(1) as f64,
            self.measured
        )
    }
}

/// The request a `last_usage` header measured: input plus cache reads and writes.
fn last_usage_request(header: &str) -> Option<u64> {
    let counts: Vec<u64> = header
        .split(':')
        .map(str::parse)
        .collect::<Result<_, _>>()
        .ok()?;
    match counts[..] {
        [input, read, write, _output] => Some(input + read + write),
        _ => None,
    }
}

/// The advance notices the runner published for `session_ref` with a sequence number
/// above `after`, in sequence order.
fn notices_since(rig: &mc_rig::Rig, session_ref: &str, after: Option<u64>) -> Vec<Usage> {
    let mut notices: Vec<Usage> = rig
        .events_ending(ADVANCED)
        .iter()
        .filter(|event| event.headers.get("session_ref").map(String::as_str) == Some(session_ref))
        .filter_map(|event| {
            let number = |name: &str| event.headers.get(name)?.parse::<u64>().ok();
            Some(Usage {
                seq: number("seq")?,
                est_tokens: number("est_tokens")?,
                window: number("window").unwrap_or(WINDOW),
                measured: event
                    .headers
                    .get("last_usage")
                    .and_then(|header| last_usage_request(header)),
            })
        })
        .filter(|usage| Some(usage.seq) > after)
        .collect();
    notices.sort_by_key(|usage| usage.seq);
    notices.dedup_by_key(|usage| usage.seq);
    notices
}

/// The newest advance notice the runner published for `session_ref`.
fn newest_usage(rig: &mc_rig::Rig, session_ref: &str) -> Option<Usage> {
    notices_since(rig, session_ref, None).pop()
}

/// The notice with the highest usage among those after `after`.
fn peak_usage(rig: &mc_rig::Rig, session_ref: &str, after: Option<u64>) -> Option<Usage> {
    notices_since(rig, session_ref, after)
        .into_iter()
        .max_by_key(|usage| usage.est_tokens * 1_000_000 / usage.window.max(1))
}

/// The applied view's version when that view carries a cut.
fn applied_cut(rig: &mc_rig::Rig, session_ref: &str) -> Option<u64> {
    let applied = applied_version(rig, session_ref)?;
    stored_views(rig, session_ref)
        .into_iter()
        .find(|(version, view)| *version == applied && !view["cut"].is_null())
        .map(|(version, _)| version)
}

/// The session's durable Setup rows in the harness store, as `(lineage, request_id)`.
fn setup_rows(rig: &mc_rig::Rig, session_ref: &str) -> Vec<(String, String)> {
    rig.query(
        "SELECT session_ref, lineage, request_id FROM harness_compaction_setup ORDER BY rowid",
    )
    .iter()
    .filter(|row| row[0] == session_ref)
    .filter_map(|row| Some((row[1].as_str()?.to_owned(), row[2].as_str()?.to_owned())))
    .collect()
}

/// The newest notice once the runner has published one after `after` and then nothing
/// newer for a moment: a turn's notices follow the run's end, one per stored entry.
async fn settled_usage(rig: &mc_rig::Rig, session_ref: &str, after: Option<u64>) -> Option<Usage> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let mut last = newest_usage(rig, session_ref);
    let mut since = tokio::time::Instant::now();
    loop {
        let now = newest_usage(rig, session_ref);
        if now != last {
            last = now;
            since = tokio::time::Instant::now();
        }
        let newer = last.is_some_and(|usage| Some(usage.seq) > after);
        if (newer && since.elapsed() >= Duration::from_millis(1_500))
            || tokio::time::Instant::now() >= deadline
        {
            return last;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

fn fold_logs(rig: &mc_rig::Rig, report: &mut Report) {
    let mut lines = BTreeSet::new();
    for needle in ["ride", "fold", "view", "coverage", "model_change"] {
        for line in rig.mc_log_lines(needle) {
            if lines.insert(line.clone()) {
                report.note(7, format!("ck-mc debug: `{line}`"));
            }
        }
    }
    report.note(7, "ride observability: the runner does not log successful compaction.ride RPC parameters; this force-band scenario does not request a model-change ride");
}

/// Every part's tag in a read page, keyed by message id and part key, with the
/// entry's ordinal.
fn tags_of(page: &Value) -> BTreeMap<(String, String), (u64, Option<String>)> {
    let mut out = BTreeMap::new();
    for entry in page["messages"].as_array().into_iter().flatten() {
        let mid = entry["message"]["info"]["id"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        let ordinal = entry["ordinal"].as_u64().unwrap_or_default();
        for tag in entry["tags"].as_array().into_iter().flatten() {
            out.insert(
                (
                    mid.clone(),
                    tag["part"].as_str().unwrap_or_default().to_owned(),
                ),
                (ordinal, tag["tag"].as_str().map(str::to_owned)),
            );
        }
    }
    out
}

/// Extract rendered prefixes from provider text, retaining duplicates so a repeated
/// part cannot pass the equality check merely because its tag is in the read page.
fn rendered_tags(messages: &str) -> Vec<String> {
    fn prefixes(text: &str, out: &mut Vec<String>) {
        for line in text.lines() {
            let Some(rest) = line.strip_prefix('§') else {
                continue;
            };
            let Some((number, _)) = rest.split_once("§ ") else {
                continue;
            };
            if !number.starts_with('0')
                && !number.is_empty()
                && number.bytes().all(|b| b.is_ascii_digit())
            {
                out.push(format!("§{number}§"));
            }
        }
    }
    let messages: Value =
        serde_json::from_str(messages).expect("recorded provider messages are JSON");
    let mut tags = Vec::new();
    for message in messages.as_array().into_iter().flatten() {
        match &message["content"] {
            Value::String(text) => prefixes(text, &mut tags),
            Value::Array(parts) => {
                for text in parts.iter().filter_map(|part| part["text"].as_str()) {
                    prefixes(text, &mut tags);
                }
            }
            _ => {}
        }
    }
    tags.sort();
    tags
}

#[test]
fn provider_tag_prefixes_preserve_multiplicity_and_ignore_body_mentions() {
    let messages = json!([
        {"role": "user", "content": [{"type": "text", "text": "§9§ a user part mentions §77§ inline"}, {"type": "text", "text": "§10§ another part"}]},
        {"role": "assistant", "content": "§9§ duplicated part\n\n§11§ merged part\n§0§ invalid\n§01§ invalid\n§-1§ invalid\n§12§no space"}
    ]);
    assert_eq!(
        rendered_tags(&messages.to_string()),
        ["§10§", "§11§", "§9§", "§9§"]
    );
}

#[test]
fn named_check_results_keep_a_failure_when_another_conjunct_passes() {
    let mut report = Report::default();
    report.check(7, "head_cut_present", false, "no cut");
    report.check(7, "lineage_changed", true, "new lineage");
    assert!(report.failed());
    let rendered = report.render("test");
    assert!(rendered.contains("Point 7: failed"));
    assert!(rendered.contains("head_cut_present=false: no cut"));
    assert!(rendered.contains("lineage_changed=true: new lineage"));
}

/// The text of an entry's text parts.
fn texts(entry: &Value) -> Vec<String> {
    entry["message"]["parts"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|p| p["type"] == "text")
        .filter_map(|p| p["text"].as_str().map(str::to_owned))
        .collect()
}

/// Capture the identities Magic Context fences at publication, without exporting
/// transcript text. Blob payloads are represented only by byte count and SHA-256.
fn mc_firing_snapshot(rig: &mc_rig::Rig, session_ref: &str) -> Value {
    let files = rig.stores_with("mc_async_compaction");
    let snapshots: Vec<_> = files
        .iter()
        .map(|file| {
            let conn = rusqlite::Connection::open_with_flags(
                file,
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
            )
            .unwrap();
            let tx = conn.unchecked_transaction().unwrap();
            let snapshot = mc_async_firing_snapshot(&tx, session_ref);
            tx.commit().unwrap();
            snapshot
        })
        .collect();
    json!({"candidate_stores":files.len(),"stores":snapshots})
}

fn mc_async_firing_snapshot(conn: &rusqlite::Connection, session_ref: &str) -> Value {
    fn rows(conn: &rusqlite::Connection, sql: &str, key: &str) -> Vec<Value> {
        let mut statement = conn.prepare(sql).unwrap();
        let columns = statement.column_count();
        statement.query_map([key], |row| {
            Ok(Value::Array((0..columns).map(|i| match row.get_ref(i).unwrap() {
                rusqlite::types::ValueRef::Null => Value::Null,
                rusqlite::types::ValueRef::Integer(n) => json!(n),
                rusqlite::types::ValueRef::Real(n) => json!(n),
                rusqlite::types::ValueRef::Text(t) => json!(String::from_utf8_lossy(t)),
                rusqlite::types::ValueRef::Blob(bytes) => json!({"bytes":bytes.len(),"sha256":format!("{:x}",Sha256::digest(bytes))}),
            }).collect()))
        }).unwrap().map(Result::unwrap).collect()
    }
    let mut snapshots = Vec::new();
    let records = rows(conn, "SELECT json_extract(state_json,'$.key.runner'),json_extract(state_json,'$.key.session'),json_extract(state_json,'$.key.harness'),json_extract(state_json,'$.generation'),json_extract(state_json,'$.lineage') FROM mc_async_compaction WHERE session_ref=?1 LIMIT 2", session_ref);
    for record in &records {
        let runner = record[0].as_str().unwrap();
        let session = record[1].as_str().unwrap();
        let harness = record[2].as_str().unwrap();
        let key = json!({"runner":runner,"session":session,"harness":harness});
        // Hash the runner/session/harness fields in struct order, then append
        // the async generation, matching the pinned provider's namespace rule.
        let key_json = format!(
            "{{\"runner\":{},\"session\":{},\"harness\":{}}}",
            serde_json::to_string(runner).unwrap(),
            serde_json::to_string(session).unwrap(),
            serde_json::to_string(harness).unwrap()
        );
        let namespace = format!(
            "mc-provider:{:x}:async:{}",
            Sha256::digest(key_json.as_bytes()),
            record[3].as_u64().unwrap()
        );
        snapshots.push(json!({
                "key":key,"namespace":namespace,"lineage":record[4],
                "historian":rows(conn,"SELECT session_id,json_extract(meta,'$.historian.state'),json_extract(meta,'$.historian.firing_seq'),json_extract(meta,'$.historian.chunk_range'),json_extract(meta,'$.historian.selected_range_identities') FROM mc_cache_state WHERE session_id=?1",&namespace),
                "identities":rows(conn,"SELECT mid,identities FROM mc_block_identities WHERE session_id=?1 ORDER BY mid LIMIT 512",&namespace),
                "messages":rows(conn,"SELECT ordinal,CAST(entry_json AS BLOB) FROM mc_async_compaction_entries WHERE session_ref=?1 ORDER BY ordinal LIMIT 512",session_ref),
                "read_index":rows(conn,"SELECT ordinal,index_json FROM mc_async_compaction_entries WHERE session_ref=?1 ORDER BY ordinal LIMIT 512",session_ref),
            }));
    }
    json!({"async_records":records.len(),"snapshots":snapshots})
}

#[test]
fn historian_diagnostics_read_the_async_namespace_without_a_legacy_mapping() {
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    conn.execute_batch("CREATE TABLE mc_async_compaction(session_ref TEXT,state_json TEXT);
        CREATE TABLE mc_cache_state(session_id TEXT,meta TEXT);
        CREATE TABLE mc_block_identities(session_id TEXT,mid TEXT,identities TEXT);
        CREATE TABLE mc_async_compaction_entries(session_ref TEXT,ordinal INTEGER,entry_json TEXT,index_json TEXT);").unwrap();
    let namespace =
        "mc-provider:7cd1eda379a2dc18eb4ced687d15ae575a13d020f07c4d5dbab2be92b9b9dbc2:async:7";
    let state = json!({"key":{"runner":"thalamus-harness","session":"probe","harness":"opencode"},"generation":7,"lineage":"lin1"});
    conn.execute(
        "INSERT INTO mc_async_compaction VALUES('ref',?1)",
        [state.to_string()],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO mc_cache_state VALUES(?1,?2)",
        rusqlite::params![
            namespace,
            json!({"historian":{"state":"Firing","selected_range_identities":[{"mid":"mid1"}]}})
                .to_string()
        ],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO mc_block_identities VALUES(?1,'mid1','identity-vector')",
        [namespace],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO mc_async_compaction_entries VALUES('ref',0,'PRIVATE_ENTRY_TEXT','{}')",
        [],
    )
    .unwrap();
    let snapshot = mc_async_firing_snapshot(&conn, "ref");
    assert_eq!(snapshot["async_records"], 1);
    assert_eq!(snapshot["snapshots"][0]["namespace"], namespace);
    assert_eq!(snapshot["snapshots"][0]["historian"][0][1], "Firing");
    assert_eq!(
        snapshot["snapshots"][0]["identities"][0][1],
        "identity-vector"
    );
    assert_eq!(snapshot["snapshots"][0]["messages"][0][1]["bytes"], 18);
    assert!(!snapshot.to_string().contains("PRIVATE_ENTRY_TEXT"));
    assert_eq!(
        mc_async_firing_snapshot(&conn, "unknown")["async_records"],
        0
    );
}

/// Drive turns until Magic Context's historian fires, then follow its fold through the
/// runner: the historian request at the scripted model, the turns that raise usage until
/// Magic Context rebuilds the history's opening with the stored summary, the view that
/// cuts the session, its application at a step boundary, the native marker after it, and
/// the request OpenCode builds once the marker stands.
///
/// When Magic Context's firing fails, or no view follows the historian's answer, the
/// fold stops there and reports Magic Context's own failure lines and the historian
/// child's runs as the runner recorded them.
async fn fold(
    rig: &Arc<mc_rig::Rig>,
    model: &mc_model::Model,
    route: &route::Route,
    report: &mut Report,
    n: &mut usize,
    advanced: &str,
    view_ready: &str,
) {
    let Some(session_ref) = runner_sessions(rig)
        .into_iter()
        .find(|(_, record)| record["session"] == SESSION)
        .map(|(session_ref, _)| session_ref)
    else {
        report.mark(
            10,
            Outcome::Failed,
            "the probe's session has no runner record",
        );
        return;
    };
    report.note(
        7,
        format!("Magic Context session_id (runner session_ref): {session_ref}"),
    );
    let trace = ViewTrace::start(rig.clone(), session_ref.clone());
    let historian_response = model.hold_historian_response();
    let start = model.seen().len();
    let announcements_before = rig.events_ending(view_ready).len();
    // The session's lineage and window start before any cut, so the cut this fold should
    // cause can be told apart from a session that never moved.
    let before_cut = head(route).await.ok();
    let lineage_before = before_cut
        .as_ref()
        .and_then(|h| h["lineage_id"].as_str().map(str::to_owned));
    let first_before = before_cut
        .as_ref()
        .and_then(|h| h["first_ordinal"].as_u64());
    let historian_at = |seen: &[mc_model::Seen]| {
        seen[start..]
            .iter()
            .position(|s| s.historian.is_some())
            .map(|i| i + start)
    };
    let failed_before = rig.mc_log_lines("historian firing failed").len();
    let firing_failed = || rig.mc_log_lines("historian firing failed").len() > failed_before;
    let mut turns = 0;
    while historian_at(&model.seen()).is_none() && !firing_failed() && turns < FOLD_TURNS {
        let (_, _, status) = turn(route, &filler(*n, FOLD_FILLER), &format!("t{n}"), false).await;
        report.step(format!("fold turn {n}: run={}", state_of(&status)));
        *n += 1;
        turns += 1;
        // The historian runs on Magic Context's schedule, after an advance notice.
        until(Duration::from_secs(5), || {
            historian_at(&model.seen()).is_some() || firing_failed()
        })
        .await;
    }
    let seen = model.seen();
    let Some(at) = historian_at(&seen) else {
        let failures = rig.mc_log_lines("historian firing failed")[failed_before..].to_vec();
        if failures.is_empty() {
            report.mark(
                10,
                Outcome::NotExercised,
                format!(
                    "Magic Context's historian did not fire within {turns} fold turns: none of the {} model requests was a historian prompt and its log names no firing",
                    seen.len()
                ),
            );
        } else {
            report.step(format!(
                "Magic Context fired its historian after {turns} fold turns; the send never reached the model"
            ));
            for line in &failures {
                report.note(10, format!("Magic Context's log: `{line}`"));
            }
            report.mark(
                10,
                Outcome::Failed,
                "the historian child was sent to the owning session's runner, which refused it before any model request; no view, cut or native marker followed",
            );
        }
        trace.report(rig, &session_ref, report);
        fold_logs(rig, report);
        return;
    };
    let request = &seen[at];
    let chunk = request.historian.expect("found by its chunk");
    let children: Vec<String> = runner_sessions(rig)
        .into_iter()
        .filter(|(s, _)| *s != session_ref)
        .map(|(_, record)| {
            format!(
                "`{}` (retention {}, no tools {}, frozen generation {}, stop_when {})",
                record["session"].as_str().unwrap_or_default(),
                record["retention"],
                record["launch"]["no_tools"],
                record["frozen"]["generation"],
                record["frozen"]["stop_when"]
            )
        })
        .collect();
    report.step(format!(
        "historian request after {turns} fold turns: model `{}`, chunk {}-{} ({} transcript blocks), {} tools offered, max_tokens {:?}",
        request.model, chunk.start, chunk.end, chunk.blocks, request.tools, request.max_tokens
    ));
    report.mark(
        10,
        Outcome::Passed,
        format!(
            "Magic Context's historian prompt for raw messages {}-{} reached the scripted model as a request for `{}` through the runner, in runner sessions {children:?}, and was answered with one compartment",
            chunk.start, chunk.end, request.model
        ),
    );

    let firing_before = read_all(route).await.ok();
    let mc_before = mc_firing_snapshot(rig, &session_ref);
    // Magic Context logs `historian firing finished for <engine sid>: <outcome>` once a
    // firing ends, after a successful one has stored its summary; `Completed(` is the
    // successful outcome.
    let finished_before = rig.mc_log_lines("historian firing finished for").len();
    let finished = || -> Vec<String> {
        rig.mc_log_lines("historian firing finished for")
            .into_iter()
            .skip(finished_before)
            .collect()
    };
    eprintln!(
        "HISTORIAN_RESPONSE_RELEASE_REQUESTED unix_ms={}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    );
    drop(historian_response);

    // A successful historian firing only stores its summary. The summary reaches a view
    // on the next pass that rebuilds the history's opening: an execute pass (usage at or
    // above the execute threshold), a ride, the force band, the ceiling or a flush. So
    // once the historian is done, the same session keeps sending real turns until its
    // usage is in the force band, then ordinary turns until a cutting view applies.
    // Plan-driven sessions freeze their model at admission, so changing the model on a
    // later session.send is not a legal way to request that rebuild.
    let applied_before = applied_version(rig, &session_ref);
    let newer = || {
        stored_views(rig, &session_ref)
            .into_iter()
            .map(|(v, _)| v)
            .filter(|v| Some(*v) > applied_before)
            .max()
    };
    let historian_started = std::time::Instant::now();
    let completed = until(HISTORIAN_LIMIT, || {
        !finished().is_empty() || firing_failed()
    })
    .await
        && finished().iter().any(|line| line.contains("Completed("));
    if let (Some(before), Ok(after)) = (firing_before, read_all(route).await) {
        let rows: Vec<Value> = before["messages"].as_array().into_iter().flatten().map(|entry| {
            let next = after["messages"].as_array().into_iter().flatten().find(|next|next["mid"]==entry["mid"]);
            let bytes = serde_json::to_vec(&entry["message"]).unwrap();
            let after_bytes = next.map(|next|serde_json::to_vec(&next["message"]).unwrap());
            json!({"mid":entry["mid"],"ordinal":entry["ordinal"],"before_sha256":format!("{:x}",Sha256::digest(&bytes)),"after_sha256":after_bytes.as_ref().map(|bytes|format!("{:x}",Sha256::digest(bytes))),"before_bytes":bytes.len(),"after_bytes":after_bytes.as_ref().map(Vec::len),"same_message":after_bytes.as_ref()==Some(&bytes),"same_tags":next.is_some_and(|next|next["tags"]==entry["tags"]),"before_tags":entry["tags"],"after_tags":next.map(|next|&next["tags"])})
        }).collect();
        report.note(7, format!("historian firing read snapshots: {}", json!({"before_lineage":before["lineage_id"],"after_lineage":after["lineage_id"],"all_messages_equal":rows.iter().all(|row|row["same_message"]==true),"all_tags_equal":rows.iter().all(|row|row["same_tags"]==true),"messages":rows})));
    }
    report.note(
        7,
        format!(
            "historian identity snapshots: {}",
            json!({"before":mc_before,"after":mc_firing_snapshot(rig,&session_ref)})
        ),
    );
    for line in rig
        .mc_log_lines("historian firing failed")
        .into_iter()
        .skip(failed_before)
    {
        report.note(7, format!("Magic Context's log: `{line}`"));
    }
    report.check(
        7,
        "historian_completed",
        completed,
        format!(
            "after {}s (limit {HISTORIAN_LIMIT:?}): Magic Context's log: {:?}",
            historian_started.elapsed().as_secs(),
            finished()
        ),
    );
    // Not a requirement: the summary alone is not expected to produce a view.
    report.note(
        7,
        format!(
            "after the historian: view_ready count {} -> {}; stored version newer than applied {:?}: {:?}; advance notices {}",
            announcements_before,
            rig.events_ending(view_ready).len(),
            applied_before,
            newer(),
            rig.events_ending(advanced).len()
        ),
    );
    if !completed {
        trace.report(rig, &session_ref, report);
        fold_logs(rig, report);
        return;
    }
    let setups_before = setup_rows(rig, &session_ref);
    let historians_before = model
        .seen()
        .iter()
        .filter(|s| s.historian.is_some())
        .count();
    report.note(
        7,
        format!(
            "durable compaction state before raising usage: {}",
            ride_evidence(rig, &session_ref)
        ),
    );

    // Raise the usage the runner reports with real content: each turn's filler is in the
    // message the model reads, and the next notice's `est_tokens` is the runner's own
    // estimate over the stored messages. The estimate leaves out what else the provider
    // request carries (system text, tool definitions), so the target is lowered until
    // the estimate plus that measured overhead stays inside the window. A turn that
    // lands short of the target is followed by another sized from the new reading.
    //
    // A view can apply at a step boundary inside one of these turns already, so the read
    // and the marker before each driving turn are kept for the cut checks below.
    const RAMP_TURNS: usize = 4;
    let mut version = None;
    let mut page_before = None;
    let mut marker_before = Value::Null;
    let mut usage = settled_usage(rig, &session_ref, None).await;
    let ramp_from = usage.map(|u| u.seq);
    report.step(format!(
        "after the historian: newest notice {}",
        usage.map_or("none".into(), |u| u.to_string())
    ));
    let mut ramp_turns = 0;
    while let Some(current) = usage {
        let overhead = measured_overhead(&notices_since(rig, &session_ref, None));
        let Some(overhead) = overhead else {
            report.note(
                7,
                "no advance notice carries a measured request, so a usage turn cannot be sized to stay inside the window",
            );
            break;
        };
        let target = ramp_target(current.window, overhead);
        if ramp_turns == RAMP_TURNS
            || current.est_tokens + 2 * RAMP_MARGIN >= target
            || current.est_tokens * 100 > current.window * 94
        {
            break;
        }
        let before_step = read_all(route).await.ok();
        let before_marker = compaction_state(rig, &session_ref)["marker"].clone();
        let request_start = model.seen().len();
        let prompt = ramp_filler(*n, current.est_tokens, target);
        let (_, _, status) = turn(route, &prompt, &format!("t{n}"), false).await;
        ramp_turns += 1;
        usage = settled_usage(rig, &session_ref, Some(current.seq)).await;
        let requests: Vec<_> = model.seen()[request_start..]
            .iter()
            .filter(|s| s.historian.is_none())
            .cloned()
            .collect();
        let opening = format!("Turn {n} filler for the live compaction probe.");
        report.step(format!(
            "usage turn {n} ({ramp_turns} of {RAMP_TURNS}): run={}; filler_bytes={}; target est_tokens {target} (measured overhead {overhead}); notice {current} -> {}; model measured input_tokens {:?}",
            state_of(&status),
            prompt.len(),
            usage.map_or("none".into(), |u| u.to_string()),
            requests.iter().map(|s| s.input_tokens).collect::<Vec<_>>()
        ));
        report.check(
            7,
            "usage_turn_completed",
            state_of(&status) == "completed",
            format!("turn {n}: {status:?}"),
        );
        report.check(
            7,
            "usage_content_reached_model",
            requests.iter().any(|s| s.messages.contains(&opening)),
            format!(
                "turn {n}'s {} filler bytes were in a provider request",
                prompt.len()
            ),
        );
        report.check(
            7,
            "usage_request_not_overflowed",
            requests.iter().all(|s| !s.overflowed),
            format!("turn {n}"),
        );
        *n += 1;
        if state_of(&status) != "completed" {
            break;
        }
        if let Some(v) = applied_cut(rig, &session_ref) {
            report.step(format!(
                "cutting view {v} applied during usage turn {}",
                *n - 1
            ));
            version = Some(v);
            page_before = before_step;
            marker_before = before_marker;
            break;
        }
    }
    report.note(
        7,
        format!(
            "durable compaction state after raising usage: {}",
            ride_evidence(rig, &session_ref)
        ),
    );
    // The highest reading since the historian finished: a turn's last notice can come
    // after a cut already shrank the history, so the newest reading alone may be lower.
    let peak = peak_usage(rig, &session_ref, ramp_from);
    report.check(
        7,
        "usage_past_default_execute",
        peak.is_some_and(|u| u.est_tokens * 100 >= u.window * DEFAULT_EXECUTE_PERCENT),
        format!(
            "highest advance notice after {ramp_turns} usage turns: {} (force band 86-94%: {}); newest: {}",
            peak.map_or("none".into(), |u| u.to_string()),
            peak.is_some_and(|u| in_force_band(u.est_tokens, u.window)),
            usage.map_or("none".into(), |u| u.to_string())
        ),
    );
    if report.failed() {
        trace.report(rig, &session_ref, report);
        fold_logs(rig, report);
        return;
    }

    // Applying a cutting view needs a model step; waiting for storage alone can
    // stop at a non-cutting delta. Keep crossing boundaries until a cutting view
    // is actually applied, without relaxing the cut requirement on timeout.
    const APPLY_TURNS: usize = 10;
    const APPLY_LIMIT: Duration = Duration::from_secs(300);
    let started = std::time::Instant::now();
    let mut apply_turns = 0;
    while version.is_none() && started.elapsed() < APPLY_LIMIT && apply_turns < APPLY_TURNS {
        let before_step = read_all(route).await.ok();
        let before_marker = compaction_state(rig, &session_ref)["marker"].clone();
        let (_, _, status) = turn(
            route,
            &format!("Cut boundary {n}."),
            &format!("t{n}"),
            false,
        )
        .await;
        let completed = state_of(&status) == "completed";
        apply_turns += 1;
        report.step(format!(
            "apply turn {n} ({apply_turns} of {APPLY_TURNS}): run={} after {}s; stored {:?}, applied {:?}, head {:?}; newest notice {}",
            state_of(&status),
            started.elapsed().as_secs(),
            newer(),
            applied_version(rig, &session_ref),
            head(route).await,
            settled_usage(rig, &session_ref, None).await.map_or("none".into(), |u| u.to_string())
        ));
        *n += 1;
        if !completed {
            report.check(7, "cut_driver_turn_completed", false, format!("{status:?}"));
            trace.report(rig, &session_ref, report);
            fold_logs(rig, report);
            return;
        }
        if let Some(v) = applied_cut(rig, &session_ref) {
            version = Some(v);
            page_before = before_step;
            marker_before = before_marker;
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    // Raising usage ran no second Setup: every lineage has exactly one Setup row, and
    // the rows from before are unchanged. A cut starts a lineage with its own Setup, so
    // a cut Magic Context published before the driver raised usage leaves more than one
    // row already; those rows are listed, not refused. Magic Context may still fire the
    // historian again on its schedule; the count is reported, not required.
    let setups_after = setup_rows(rig, &session_ref);
    let mut lineages = std::collections::BTreeSet::new();
    report.check(
        7,
        "no_second_setup",
        !setups_before.is_empty()
            && setups_after
                .iter()
                .all(|(lineage, _)| lineages.insert(lineage.clone()))
            && setups_before.iter().all(|row| setups_after.contains(row)),
        format!(
            "harness_compaction_setup rows for the session (lineage, request_id): before raising usage {setups_before:?}, after {setups_after:?}"
        ),
    );
    report.note(
        7,
        format!(
            "historian requests at the model: {historians_before} before raising usage, {} at the end",
            model.seen().iter().filter(|s| s.historian.is_some()).count()
        ),
    );
    let emergency: Vec<String> = notices_since(rig, &session_ref, ramp_from)
        .into_iter()
        .filter(|u| u.est_tokens * 100 > u.window * 94)
        .map(|u| u.to_string())
        .collect();
    report.check(
        7,
        "no_notice_above_94_percent",
        emergency.is_empty(),
        format!("notices since the historian above 94%: {emergency:?}"),
    );
    trace.report(rig, &session_ref, report);
    for event in rig.events_ending(view_ready) {
        report.note(
            7,
            format!("view_ready announcement headers: {:?}", event.headers),
        );
    }
    fold_logs(rig, report);
    report.check(7, "cutting_view_applied", version.is_some(), format!("applied cut version={version:?} after {ramp_turns} usage turns and {apply_turns} ordinary turns (limit {APPLY_TURNS}, {APPLY_LIMIT:?})"));
    let Some(version) = version else {
        return;
    };
    until(Duration::from_secs(20), || {
        compaction_state(rig, &session_ref)["marker"]["version"] == version
    })
    .await;
    let applied = applied_version(rig, &session_ref);
    let marker = compaction_state(rig, &session_ref)["marker"].clone();
    let through = marker["written"]["through_ordinal"].as_u64();
    let view_through = stored_views(rig, &session_ref)
        .into_iter()
        .find(|(v, _)| *v == version)
        .and_then(|(_, view)| view["cut"]["through_ordinal"].as_u64());
    report.check(
        7,
        "marker_absent_before_apply",
        marker_before["version"] != version,
        format!("before the applying step: {marker_before}"),
    );
    report.check(
        7,
        "applied_version_matches_cut",
        applied == Some(version),
        format!("cut view {version}, applied {applied:?}"),
    );
    report.check(
        7,
        "marker_version_matches_cut",
        marker["version"] == version,
        format!("marker {marker}"),
    );
    report.check(
        7,
        "marker_has_cut_ordinal",
        through.is_some(),
        format!("through_ordinal={through:?}"),
    );
    report.check(
        7,
        "marker_matches_view_cut",
        through.is_some() && through == view_through,
        format!("view {version} cut through={view_through:?}, marker through={through:?}"),
    );
    let Some(through) = through else {
        return;
    };
    // OpenCode's own history assembly after the marker: the next provider request
    // leaves out every message through the cut. The shim only inserts the view's
    // replacement in front of the retained tail, so a dropped message's text or tag
    // can only reach the model if OpenCode itself still sends it.
    // Read while the provider holds its response. A read after completion also
    // contains the new assistant reply, which was never input to this request.
    let mark = model.seen().len();
    let release = model.hold_next_response();
    let send_id = format!("t{n}");
    let ((_, _, status), (page_after, snapshot_held)) = tokio::join!(
        turn(route, "The first turn after the cut.", &send_id, false),
        async {
            let received = until(Duration::from_secs(20), || {
                model.seen()[mark..].iter().any(|s| s.historian.is_none())
            })
            .await;
            let mut page = None;
            if received {
                // Finished-message ingestion is asynchronous. The held response
                // leaves time for the current user prompt to reach session.read.
                let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
                while tokio::time::Instant::now() < deadline {
                    let candidate = read_all(route).await.ok();
                    if candidate.as_ref().is_some_and(|page| {
                        page["messages"]
                            .as_array()
                            .into_iter()
                            .flatten()
                            .any(|entry| {
                                texts(entry)
                                    .iter()
                                    .any(|t| t == "The first turn after the cut.")
                            })
                    }) {
                        page = candidate;
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
            let snapshot_held = page.is_some() && release.pending();
            drop(release);
            (page, snapshot_held)
        }
    );
    report.step(format!(
        "turn {n} after the marker: run={}",
        state_of(&status)
    ));
    report.check(
        7,
        "post_cut_turn_completed",
        state_of(&status) == "completed",
        format!("{status:?}"),
    );
    report.check(
        7,
        "post_cut_snapshot_while_held",
        snapshot_held,
        "session.read returned before the provider released its new assistant response",
    );
    *n += 1;
    let after: Vec<_> = model.seen()[mark..]
        .iter()
        .filter(|s| s.historian.is_none())
        .cloned()
        .collect();
    let (Some(before), Some(after_page), Some(last)) = (page_before, page_after, after.last())
    else {
        report.check(
            7,
            "post_cut_snapshot_available",
            false,
            "the reads or the request after the marker were not available",
        );
        return;
    };
    let entries = before["messages"].as_array().cloned().unwrap_or_default();
    // The probe's own prompts are unique per turn; the fake model's replies repeat.
    let dropped_text: Vec<String> = entries
        .iter()
        .filter(|e| e["ordinal"].as_u64().is_some_and(|o| o <= through))
        .filter(|e| e["message"]["info"]["role"] == "user")
        .flat_map(texts)
        .filter(|t| !t.is_empty())
        .collect();
    // The request holds the messages as JSON, so each text is looked for escaped.
    let leaked = dropped_text
        .iter()
        .filter(|t| {
            let quoted = serde_json::to_string(t).unwrap();
            last.messages.contains(&quoted[1..quoted.len() - 1])
        })
        .count();
    let (tags_before, tags_after) = (tags_of(&before), tags_of(&after_page));
    let retained_parts = tags_before
        .values()
        .filter(|(ordinal, _)| *ordinal > through)
        .count();
    let retained_same = tags_before
        .iter()
        .filter(|(_, (ordinal, _))| *ordinal > through)
        .all(|(key, value)| tags_after.get(key) == Some(value));
    let dropped_tags: Vec<String> = tags_before
        .values()
        .filter(|(ordinal, _)| *ordinal <= through)
        .filter_map(|(_, tag)| tag.clone())
        .collect();
    let tags_sent = dropped_tags
        .iter()
        .filter(|tag| last.messages.contains(tag.as_str()))
        .count();

    // The cut that follows an applied view: a new lineage, a window that starts above
    // ordinal 0, a read below that start refused by name, and OpenCode's own native
    // marker. A cut that exists only in the runner's store would leave OpenCode sending
    // the messages the view replaced, so the marker is read from OpenCode's database.
    let head_now = head(route).await;
    let (lineage_after, first_after) = head_now
        .as_ref()
        .ok()
        .map(|h| {
            (
                h["lineage_id"].as_str().map(str::to_owned),
                h["first_ordinal"].as_u64(),
            )
        })
        .unwrap_or_default();
    let cut_present = head_now.as_ref().ok().is_some_and(|h| !h["cut"].is_null());
    let lineage_moved = lineage_after.is_some() && lineage_after != lineage_before;
    let window_moved = first_after.is_some_and(|first| first > 0);
    // A read below the window's start must be refused by name, which is how a reader
    // learns the history it asked for is no longer served.
    let refused_below = matches!(
        call(route, "session.read", json!({"from_ordinal": 0, "limit": 10})).await,
        Err(error) if error["code"] == "before_lineage_start"
    );
    // The same refusal one ordinal below the window, on the new lineage itself: the
    // cut's last entry is no longer served there either.
    let below_cut = call(
        route,
        "session.read",
        json!({"from_ordinal": through, "limit": 10, "lineage_id": lineage_after}),
    )
    .await;
    let refused_at_cut =
        matches!(&below_cut, Err(error) if error["code"] == "before_lineage_start");
    let native = rig.native_marker();
    let native_written = native.is_some();
    // The marker's place in OpenCode's own load order (time_created, id): directly after
    // the cut's last message and directly before the first retained one.
    let mid_at = |page: &Value, ordinal: u64| {
        page["messages"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|entry| entry["ordinal"].as_u64() == Some(ordinal))
            .and_then(|entry| entry["message"]["info"]["id"].as_str().map(str::to_owned))
    };
    let cut_mid = mid_at(&before, through);
    let tail_mid = mid_at(&before, through + 1).or_else(|| mid_at(&after_page, through + 1));
    let (marker_placed, placement) = match (&native, &cut_mid) {
        (Some(native), Some(cut_mid)) => marker_position(native, cut_mid, tail_mid.as_deref()),
        _ => (false, json!({"cut_mid": cut_mid, "native": native})),
    };
    report.check(7, "head_cut_present", cut_present, format!("{head_now:?}"));
    report.check(
        7,
        "lineage_changed",
        lineage_moved,
        format!("{lineage_before:?} -> {lineage_after:?}"),
    );
    report.check(
        7,
        "window_start_advanced",
        window_moved && first_after == Some(through + 1),
        format!("first_ordinal {first_before:?} -> {first_after:?}, marker through={through}"),
    );
    report.check(
        7,
        "read_below_start_refused",
        refused_below,
        "read from 0 refused before_lineage_start",
    );
    report.check(
        7,
        "read_at_cut_refused_on_new_lineage",
        refused_at_cut,
        format!("read from {through} on lineage {lineage_after:?}: {below_cut:?}"),
    );
    report.check(
        7,
        "native_marker_in_opencode",
        native_written,
        format!("{native:?}"),
    );
    report.check(
        7,
        "native_marker_at_cut_position",
        marker_placed,
        placement.to_string(),
    );
    let no_native_in_read = after_page["messages"].as_array().is_some_and(|messages| {
        messages.iter().all(|e| {
            e["message"]["info"]["summary"] != true
                && !e["message"]["parts"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .any(|p| p["type"] == "compaction")
        })
    });
    report.check(
        7,
        "no_native_marker_in_read",
        no_native_in_read,
        "session.read exposes no summary or compaction part",
    );
    report.check(
        7,
        "dropped_prompts_observed",
        !dropped_text.is_empty(),
        format!("{} prompts through {through}", dropped_text.len()),
    );
    report.check(
        7,
        "no_dropped_prompt_at_model",
        leaked == 0,
        format!(
            "{leaked} of {} dropped prompts reached the model",
            dropped_text.len()
        ),
    );
    report.check(
        7,
        "retained_parts_observed",
        retained_parts > 0,
        format!("{retained_parts} parts above {through}"),
    );
    report.check(
        7,
        "retained_tags_unchanged",
        retained_same,
        "retained parts kept their original ordinal and tag",
    );
    report.check(
        7,
        "dropped_tags_observed",
        !dropped_tags.is_empty(),
        format!("{} tags through {through}", dropped_tags.len()),
    );
    report.check(
        7,
        "no_dropped_tag_at_model",
        tags_sent == 0,
        format!(
            "{tags_sent} of {} dropped tags reached the model",
            dropped_tags.len()
        ),
    );

    // The tags the model saw after the cut must be the tags the session serves for the
    // same parts at or above the window's start. A mismatch means the plugin numbered
    // the window differently from what the runner reports.
    let mut served_after: Vec<String> = tags_of(&after_page)
        .into_values()
        .filter_map(|(_, tag)| tag)
        .collect();
    served_after.sort();
    let model_tags = rendered_tags(&last.messages);
    report.check(
        7,
        "post_cut_tags_nonempty",
        !served_after.is_empty(),
        format!("tags at or above {first_after:?}: {served_after:?}"),
    );
    report.check(
        7,
        "post_cut_tags_equal",
        model_tags == served_after,
        format!(
            "session.read={served_after:?}; model={model_tags:?}; {} provider messages",
            last.message_count
        ),
    );
}

async fn scenario(rig: &Arc<mc_rig::Rig>, model: &mc_model::Model, report: &mut Report) {
    rig.observe().await;
    let account = rig.account.lock().unwrap().clone().unwrap();
    report.note(
        1,
        "the observer obtained its bus credential from ck-bus's `ckbus.credential`; the module's own credential is checked by its effect (a published notice)",
    );
    let route = rig.route(SESSION).await;
    let advanced = ADVANCED;
    let view_ready = VIEW_READY;

    // Magic Context connects its compaction bus in the background after it registers,
    // and its Setup is refused until that link attaches. The link's state is in its
    // health answer, so wait for the link rather than retrying Setup.
    let bus = rig.wait_for_mc_bus(Duration::from_secs(60)).await;
    report.note(
        3,
        format!(
            "before Setup, Magic Context's health report put its compaction bus link at {bus:?}"
        ),
    );
    assert!(
        bus.is_ok(),
        "Magic Context's compaction bus never reported connected: {bus:?}"
    );

    // Setup, then several tagged turns, each followed by an advance notice.
    let (reply, _, status) =
        turn(&route, "Hello from the live compaction probe.", "t1", true).await;
    report.step(format!(
        "turn 1 (Setup): send={} run={}",
        reply
            .as_ref()
            .map_or_else(|e| e.to_string(), |r| r["state"].to_string()),
        state_of(&status)
    ));
    if state_of(&status) == "completed" {
        report.mark(
            3,
            Outcome::Passed,
            "the first run, which needs Setup before its model call, completed: Setup answered `ready` (the request named the project root, session, harness, model, serializer profile and the window OpenCode resolved)",
        );
    } else {
        report.mark(
            3,
            Outcome::Failed,
            format!(
                "the first run ended `{}`: {}",
                state_of(&status),
                status.map(|s| s.to_string()).unwrap_or_default()
            ),
        );
        return;
    }
    let mut n = 2;
    for _ in 0..3 {
        let (_, _, status) = turn(
            &route,
            &format!("Short turn {n} from the probe."),
            &format!("t{n}"),
            false,
        )
        .await;
        report.step(format!("turn {n}: run={}", state_of(&status)));
        n += 1;
    }
    until(Duration::from_secs(20), || {
        !rig.events_ending(advanced).is_empty()
    })
    .await;
    let page = read_all(&route).await;
    check_reads_and_notices(report, &account, &rig.events_ending(advanced), &page);
    let first_page = page.ok();

    // Magic Context's historian (its background summarizer, run here through the
    // runner with the scripted model) summarizes the session's oldest messages, and
    // the view carrying that summary replaces them in what the model is sent.
    fold(rig, model, &route, report, &mut n, advanced, view_ready).await;
    if report.failed() || std::env::var_os("MC_LIVE_FOLD_ONLY").is_some() {
        return;
    }

    // One provider overflow: the model refuses the next request as too long. The
    // runner records what the provider stated and holds its next step for a view
    // newer than the one that overflowed.
    let applied_before_overflow: Vec<String> = rig
        .query("SELECT version FROM runner_compaction_applied")
        .iter()
        .filter_map(|row| row[0].as_str().map(str::to_owned))
        .collect();
    model.shared.lock().unwrap().overflow_next = Some(format!(
        "This model's maximum context length is {WINDOW} tokens. However, your messages resulted in {} tokens.",
        WINDOW + 500
    ));
    let (_, _, status) = turn(
        &route,
        "A turn the provider refuses as too long.",
        &format!("t{n}"),
        false,
    )
    .await;
    n += 1;
    let recorded = rig
        .query("SELECT state FROM harness_compaction_state")
        .iter()
        .filter_map(|row| {
            row[0]
                .as_str()
                .and_then(|s| serde_json::from_str::<Value>(s).ok())
        })
        .map(|s| s["overflow"].clone())
        .find(|o| !o.is_null());
    report.step(format!("overflow turn: run={}", state_of(&status)));
    report.note(
        9,
        format!(
            "provider overflow: the run ended `{}` ({}); the runner recorded the overflow as {}",
            state_of(&status),
            status
                .as_ref()
                .map(|s| s["error"]["provider_code"].to_string())
                .unwrap_or_default(),
            recorded
                .map(|o| o.to_string())
                .unwrap_or_else(|| "nothing".into())
        ),
    );

    // The next steps: a view newer than the overflowed one must apply before a request
    // goes out again. Magic Context announces views on its own schedule; a few turns
    // give it the chance.
    let before = model.seen().len();
    let mut applied_after = None;
    for _ in 0..3 {
        let (_, statuses, status) = turn(&route, &filler(n, 3_000), &format!("t{n}"), false).await;
        let waited = statuses
            .iter()
            .any(|s| s.to_string().contains("context_ceiling_wait"));
        report.step(format!(
            "turn {n} after the overflow: waited={waited} run={}",
            state_of(&status)
        ));
        n += 1;
        // The fold may already have applied a view; only a newer one counts here.
        let applied = rig.query("SELECT version FROM runner_compaction_applied");
        if let Some(version) = applied
            .first()
            .and_then(|row| row[0].as_str())
            .map(str::to_owned)
            .filter(|v| !applied_before_overflow.contains(v))
        {
            applied_after = Some(version);
            break;
        }
    }
    until(Duration::from_secs(30), || {
        !rig.events_ending(view_ready).is_empty()
    })
    .await;
    let readies = rig.events_ending(view_ready);
    for ready in &readies {
        report.note(
            5,
            format!(
                "Magic Context announced `{}` version {} (header names {:?})",
                ready.subject.replace(&account, "<acct>"),
                ready
                    .headers
                    .get("view_version")
                    .cloned()
                    .unwrap_or_default(),
                ready.headers.keys().collect::<Vec<_>>()
            ),
        );
    }
    let stored = rig.query("SELECT version FROM runner_compaction_view");
    let seen = model.seen();
    let counts: Vec<_> = seen[before..].iter().map(|s| s.message_count).collect();
    let first_prompt_kept = seen[before..]
        .iter()
        .any(|s| s.messages.contains("Hello from the live compaction probe."));
    match &applied_after {
        Some(version) => {
            let announced = readies
                .iter()
                .any(|r| r.headers.get("view_version") == Some(version));
            report.mark(
                6,
                if announced { Outcome::Passed } else { Outcome::Failed },
                format!(
                    "view version {version} was announced on the bus ({announced}), fetched, stored ({stored:?}) and applied at the next step boundary; the model read {counts:?} messages in the steps after; the session's first prompt still reached the model verbatim: {first_prompt_kept}"
                ),
            );
        }
        None => report.mark(
            6,
            Outcome::NotExercised,
            format!(
                "no view applied after the overflow; views stored: {stored:?}; announcements: {}",
                readies.len()
            ),
        ),
    }
    // A ceiling wait pushed past the window: one prompt larger than the whole window.
    let before = model.seen().len();
    let huge = filler(n, (WINDOW as usize) * 4 + 4_000);
    let started = std::time::Instant::now();
    let (_, statuses, status) = turn(&route, &huge, &format!("t{n}"), false).await;
    let held = started.elapsed();
    let waited = statuses
        .iter()
        .any(|s| s.to_string().contains("context_ceiling_wait"));
    // Magic Context may fire its historian while the prompt waits, to make room. Those
    // requests go to the historian model, which has a window of its own, so each
    // request is compared with the window of the model it names.
    let windows = model.shared.lock().unwrap().windows.clone();
    let sent_over = model.seen()[before..]
        .iter()
        .any(|s| s.input_tokens > windows.get(&s.model).copied().unwrap_or(WINDOW));
    report.step(format!(
        "ceiling turn: active wait reported={waited} run={} after {}s; requests over the window sent={sent_over}",
        state_of(&status),
        held.as_secs()
    ));
    let detail = status
        .as_ref()
        .map(|s| s["context_ceiling"].clone())
        .unwrap_or_default();
    let typed = state_of(&status) == "context_ceiling";
    report.mark(
        9,
        if waited && typed && !sent_over { Outcome::Passed } else { Outcome::Failed },
        format!(
            "a prompt above the {WINDOW}-token window: the run reported an active `context_ceiling_wait` ({waited}) and ended `{}` with detail {detail} after {}s; no request over its model's window reached the model: {}",
            state_of(&status),
            held.as_secs(),
            !sent_over
        ),
    );
    report.note(
        9,
        "the overflow's stated limit was recorded separately from the size-based ceiling pause (above); Magic Context's own use of `overflow` on the ride was not observed from the runner side",
    );

    // Every notice after the view applied names it.
    let after_apply = rig.events_ending(advanced);
    let reporting: Vec<_> = after_apply
        .iter()
        .filter_map(|n| n.headers.get("applied_view_version").cloned())
        .collect();
    report.note(
        7,
        format!(
            "notices after the view applied report `applied_view_version` {:?}",
            reporting
        ),
    );
    if let Some(version) = &applied_after {
        report.mark(
            7,
            if reporting.iter().filter(|v| *v == version).count() >= 2 { Outcome::Passed } else { Outcome::Failed },
            "the applied version is reported on every later notice (at least twice); refusal, deferral, companion and revert facts were not exercised",
        );
    }

    // A module restart mid-session, with a notice recorded while the bus is stopped:
    // it must be published after the restart under the same sequence number. A
    // second session is used: the first one's standing ceiling refusal refuses every
    // send, so it writes nothing more.
    let second = format!("{SESSION}-restart");
    let route_b = rig.route(&second).await;
    let (_, _, status) = turn(&route_b, "Hello from the restart session.", "r1", true).await;
    report.step(format!(
        "restart session turn 1 (Setup): run={}",
        state_of(&status)
    ));
    let notices_before = rig.events_ending(advanced).len();
    assert!(thalamus_harness_module::process_identity::signal_process(
        &rig.bus_identity,
        libc::SIGSTOP
    )
    .unwrap());
    let (_, _, status) = turn(&route_b, "A turn while the bus is stopped.", "r2", false).await;
    // The turn's entries are written; their notice cannot be published.
    let recorded = until(Duration::from_secs(60), || {
        !rig.query("SELECT seq FROM runner_compaction_notice")
            .is_empty()
    })
    .await;
    let pending = rig.query("SELECT session, seq FROM runner_compaction_notice");
    report.step(format!(
        "bus stopped: turn run={}; notices recorded and left unpublished: {recorded} ({} rows)",
        state_of(&status),
        pending.len()
    ));
    let (old, new) = rig.restart_harness().await;
    assert!(thalamus_harness_module::process_identity::signal_process(
        &rig.bus_identity,
        libc::SIGCONT
    )
    .unwrap());
    report.step(format!(
        "harness module killed and restarted by the daemon: pid {old} -> {new}"
    ));
    let pending_ids: Vec<String> = pending
        .iter()
        .filter_map(|row| {
            Some(format!(
                "{}:advanced:{}",
                row[0].as_str()?,
                row[1].as_str()?
            ))
        })
        .collect();
    let republished = until(Duration::from_secs(90), || {
        let ids: Vec<String> = rig.events_ending(advanced)[notices_before..]
            .iter()
            .filter_map(|e| e.headers.get("Nats-Msg-Id").cloned())
            .collect();
        !pending_ids.is_empty() && pending_ids.iter().all(|id| ids.contains(id))
    })
    .await;
    let ids: Vec<String> = rig.events_ending(advanced)[notices_before..]
        .iter()
        .filter_map(|e| e.headers.get("Nats-Msg-Id").map(|id| scrub_ref(id)))
        .collect();
    report.mark(
        5,
        if republished { Outcome::Passed } else { Outcome::Failed },
        format!(
            "after the restart the notices recorded while the bus was stopped ({:?}) were published as {ids:?}, keeping their sequence numbers",
            pending_ids.iter().map(|id| scrub_ref(id)).collect::<Vec<_>>()
        ),
    );
    let route_b = rig.route(&second).await;
    let (reply, _, status) = turn(&route_b, "A turn after the module restart.", "r3", false).await;
    report.step(format!(
        "restart session turn after the restart: send={} run={}",
        reply
            .as_ref()
            .map_or_else(|e| e.to_string(), |r| r["state"].to_string()),
        state_of(&status)
    ));

    match rig.consumers().await {
        Ok(consumers) => {
            let ours = consumers
                .iter()
                .any(|(name, _)| name == "m_thalamus-harness");
            let theirs = consumers.iter().any(|(name, _)| name == "m_magic-context");
            report.mark(
                2,
                if ours && theirs {
                    Outcome::Passed
                } else {
                    Outcome::Failed
                },
                format!("durable consumers on the account EVENT stream: {consumers:?}"),
            );
        }
        Err(error) => report.note(
            2,
            format!("the EVENT stream's consumers could not be listed: {error}"),
        ),
    }
    report.mark(
        8,
        Outcome::NotExercised,
        "the fake model emits no signed reasoning and no cache TTL, so neither rule was exercised live",
    );
    // Point 10 of the live-attach checklist (the historian's own runner session) is
    // reported by `fold`, which drives it.

    // Reads never change bytes once served.
    // The module restarted: the first session's route is opened again.
    let route = rig.route(SESSION).await;
    if let (Some(first), Ok(last), Ok(head_now)) =
        (first_page, read_all(&route).await, head(&route).await)
    {
        let earlier: Vec<_> = first["messages"].as_array().cloned().unwrap_or_default();
        let later: Vec<_> = last["messages"].as_array().cloned().unwrap_or_default();
        // A cut mints a new lineage and drops the entries below its first ordinal, so a
        // re-read can only be compared inside the surviving window. The lineage must have
        // moved if and only if the session reports a cut.
        let first_ordinal = head_now["first_ordinal"].as_u64().unwrap_or(0);
        let cut_present = !head_now["cut"].is_null();
        let same_lineage = first["lineage_id"] == last["lineage_id"];
        let lineage_matches_cut = same_lineage != cut_present;
        let stable = earlier
            .iter()
            .filter(|entry| {
                entry["ordinal"]
                    .as_u64()
                    .is_some_and(|o| o >= first_ordinal)
            })
            .all(|entry| {
                later
                    .iter()
                    .find(|l| l["mid"] == entry["mid"])
                    .is_some_and(|l| {
                        l["message"] == entry["message"] && l["ordinal"] == entry["ordinal"]
                    })
            });
        let markers = later.iter().any(|entry| {
            entry["message"]["info"]["summary"] == true
                || entry["message"]["parts"]
                    .as_array()
                    .is_some_and(|parts| parts.iter().any(|p| p["type"] == "compaction"))
        });
        report.mark(
            4,
            if stable && lineage_matches_cut && !markers { Outcome::Passed } else { Outcome::Failed },
            format!(
                "re-read at the end ({} entries, same lineage: {same_lineage}, cut reported: {cut_present}, lineage changed iff cut: {lineage_matches_cut}, first ordinal {first_ordinal}): every entry at or above {first_ordinal} is byte-identical at its ordinal: {stable}; native compaction markers served: {markers}",
                later.len()
            ),
        );
    }
}

/// A header value as the evidence keeps it: the session reference (a digest of the
/// private project path) is replaced by its name, everything else is kept.
fn scrub_header(name: &str, value: &str) -> String {
    match name {
        "session_ref" => "<session_ref>".into(),
        "Nats-Msg-Id" => scrub_ref(value),
        _ => value.into(),
    }
}

/// Session references are digests; keep only their shape in the evidence.
fn scrub_ref(id: &str) -> String {
    match id.split_once(':') {
        Some((_, rest)) => format!("<session_ref>:{rest}"),
        None => id.into(),
    }
}

fn check_reads_and_notices(
    report: &mut Report,
    account: &str,
    notices: &[mc_rig::BusEvent],
    page: &Result<Value, Value>,
) {
    let Ok(page) = page else {
        report.mark(
            4,
            Outcome::Failed,
            format!("session.read refused: {page:?}"),
        );
        return;
    };
    let messages = page["messages"].as_array().cloned().unwrap_or_default();
    let mut key_problems = Vec::new();
    let mut unfinished = Vec::new();
    for entry in &messages {
        let parts = entry["message"]["parts"].as_array().map_or(0, Vec::len);
        let tags = entry["tags"].as_array().cloned().unwrap_or_default();
        let keys: Vec<String> = tags
            .iter()
            .filter_map(|t| t["part"].as_str().map(str::to_owned))
            .collect();
        let expected: Vec<String> = (0..parts).map(|i| i.to_string()).collect();
        if keys != expected {
            key_problems.push(format!("ordinal {}: part keys {keys:?}", entry["ordinal"]));
        }
        let role = entry["message"]["info"]["role"]
            .as_str()
            .unwrap_or_default();
        if role == "assistant" && !entry["message"]["info"]["time"]["completed"].is_number() {
            unfinished.push(entry["ordinal"].clone());
        }
    }
    let tagged = messages
        .iter()
        .flat_map(|e| e["tags"].as_array().cloned().unwrap_or_default())
        .filter(|t| t.get("tag").is_some())
        .count();
    report.check(
        4,
        "read_nonempty",
        !messages.is_empty(),
        format!("{} entries", messages.len()),
    );
    report.check(
        4,
        "read_finished",
        unfinished.is_empty(),
        format!("unfinished ordinals: {unfinished:?}"),
    );
    report.check(
        4,
        "read_part_keys",
        key_problems.is_empty(),
        format!("one tag row per part with decimal keys; problems: {key_problems:?}"),
    );
    report.check(
        4,
        "read_tagged",
        tagged > 0,
        format!("{tagged} tagged parts"),
    );
    let subject = format!("ck.{account}.event.thalamus-harness.compaction.advanced.v1");
    let well_formed = !notices.is_empty()
        && notices.iter().all(|n| {
            n.subject == subject
                && n.headers
                    .get("Nats-Msg-Id")
                    .is_some_and(|id| id.contains(":advanced:"))
                && n.headers.contains_key("Ck-Content-Digest")
                && n.payload.is_empty()
        });
    let seqs: Vec<String> = notices
        .iter()
        .filter_map(|n| n.headers.get("Nats-Msg-Id").map(|id| scrub_ref(id)))
        .collect();
    report.mark(
        5,
        if well_formed { Outcome::Passed } else { Outcome::Failed },
        format!(
            "{} advance notices on `ck.<acct>.event.thalamus-harness.compaction.advanced.v1`, empty bodies with digest headers, ids {seqs:?}",
            notices.len()
        ),
    );
    report.mark(
        1,
        if well_formed { Outcome::Passed } else { Outcome::Failed },
        "the harness module published on its account subject with a credential it obtained through `ckbus.credential` (no unauthenticated path exists in the module)",
    );
    if let Some(head) = notices.first() {
        report.note(
            5,
            format!(
                "notice header names: {:?}",
                head.headers.keys().collect::<Vec<_>>()
            ),
        );
    }
}

/// The engine session ids (`mc-provider:<hex>:async:<generation>`) that Magic Context's
/// log names, in first-seen order. Magic Context keys its pass trace by this id, not by
/// the runner's `session_ref`.
fn engine_sids<'a>(lines: impl IntoIterator<Item = &'a str>) -> Vec<String> {
    const PREFIX: &str = "mc-provider:";
    let mut out = Vec::new();
    for line in lines {
        let mut rest = line;
        while let Some(at) = rest.find(PREFIX) {
            rest = &rest[at + PREFIX.len()..];
            let hex = rest.len()
                - rest
                    .trim_start_matches(|c: char| c.is_ascii_hexdigit())
                    .len();
            let Some(generation) = rest[hex..].strip_prefix(":async:") else {
                continue;
            };
            let digits = generation.len()
                - generation
                    .trim_start_matches(|c: char| c.is_ascii_digit())
                    .len();
            if hex > 0 && digits > 0 {
                let sid = format!("{PREFIX}{}:async:{}", &rest[..hex], &generation[..digits]);
                if !out.contains(&sid) {
                    out.push(sid);
                }
            }
        }
    }
    out
}

#[test]
fn engine_sids_are_read_from_log_text_once_each() {
    let lines = [
        "DEBUG pass session=mc-provider:ab12:async:0 kind=defer",
        "DEBUG pass session=mc-provider:ab12:async:0 again, then mc-provider:cd:async:17.",
        "mc-provider:zz:async:1 mc-provider:ef:async: mc-provider::async:3",
    ];
    assert_eq!(
        engine_sids(lines),
        ["mc-provider:ab12:async:0", "mc-provider:cd:async:17"]
    );
}

/// One SQLite cell as JSON. Blobs are decoded as UTF-8 text when they are text (the
/// harness stores its Setup request and receipt as JSON bytes), and base64 otherwise.
fn cell(value: rusqlite::types::ValueRef<'_>) -> Value {
    use base64::Engine as _;
    match value {
        rusqlite::types::ValueRef::Null => Value::Null,
        rusqlite::types::ValueRef::Integer(n) => json!(n),
        rusqlite::types::ValueRef::Real(n) => json!(n),
        rusqlite::types::ValueRef::Text(t) => json!(String::from_utf8_lossy(t)),
        rusqlite::types::ValueRef::Blob(bytes) => match std::str::from_utf8(bytes) {
            Ok(text) => json!({"blob_utf8": text}),
            Err(_) => {
                json!({"blob_base64": base64::engine::general_purpose::STANDARD.encode(bytes)})
            }
        },
    }
}

/// Every row `sql` selects from the store at `path`, each as an object keyed by column
/// name. A missing table or column is returned as the error text, so an export never
/// stops at the first store that lacks it.
fn sql_rows(path: &Path, sql: &str, params: &[&str]) -> Value {
    let rows = (|| -> rusqlite::Result<Vec<Value>> {
        let conn = rusqlite::Connection::open_with_flags(
            path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )?;
        let mut statement = conn.prepare(sql)?;
        let names: Vec<String> = statement
            .column_names()
            .iter()
            .map(|name| name.to_string())
            .collect();
        let rows = statement.query_map(rusqlite::params_from_iter(params), |row| {
            let mut object = serde_json::Map::new();
            for (index, name) in names.iter().enumerate() {
                object.insert(name.clone(), cell(row.get_ref(index)?));
            }
            Ok(Value::Object(object))
        })?;
        rows.collect()
    })();
    match rows {
        Ok(rows) => Value::Array(rows),
        Err(error) => json!({"error": error.to_string()}),
    }
}

/// The rows that explain Magic Context's decisions and the runner's notices, read while
/// the private run folder still exists (the Linux driver deletes it when the job ends):
/// Magic Context's pass trace for every engine session id its log names, the harness
/// store's Setup request and receipt rows for the probe's session, and the full headers
/// of every advance notice and `view_ready` announcement the observer saw on the bus.
fn export_runtime_rows(rig: &mc_rig::Rig) -> Value {
    let session_ref = runner_sessions(rig)
        .into_iter()
        .find(|(_, record)| record["session"] == SESSION)
        .map(|(session_ref, _)| session_ref);
    let log = rig.mc_log_lines("mc-provider:");
    let sids = engine_sids(log.iter().map(String::as_str));
    // The namespace Magic Context derives for the probe's session from its async record,
    // so the log's ids can be told apart (a historian child has ids of its own).
    let derived: Vec<Value> = session_ref
        .as_deref()
        .map(|session_ref| {
            mc_firing_snapshot(rig, session_ref)["stores"]
                .as_array()
                .into_iter()
                .flatten()
                .flat_map(|store| store["snapshots"].as_array().cloned().unwrap_or_default())
                .map(|snapshot| snapshot["namespace"].clone())
                .collect()
        })
        .unwrap_or_default();
    let relative = |path: &Path| {
        path.strip_prefix(&rig.root)
            .unwrap_or(path)
            .display()
            .to_string()
    };
    let trace: Vec<Value> = rig
        .stores_with("mc_pass_trace")
        .iter()
        .map(|store| {
            let sessions: Vec<Value> = sids
                .iter()
                .map(|sid| {
                    json!({
                        "engine_sid": sid,
                        "mc_pass_trace": sql_rows(store, "SELECT * FROM mc_pass_trace WHERE session_id = ?1", &[sid]),
                        "mc_pass_trace_history": sql_rows(store, "SELECT kind, seq, entry FROM mc_pass_trace_history WHERE session_id = ?1 ORDER BY kind, seq", &[sid]),
                    })
                })
                .collect();
            json!({"store": relative(store), "sessions": sessions})
        })
        .collect();
    let setup: Vec<Value> = rig
        .stores_with("harness_compaction_setup")
        .iter()
        .map(|store| {
            let rows = match &session_ref {
                Some(session_ref) => sql_rows(
                    store,
                    "SELECT * FROM harness_compaction_setup WHERE session_ref = ?1 ORDER BY rowid",
                    &[session_ref],
                ),
                None => sql_rows(
                    store,
                    "SELECT * FROM harness_compaction_setup ORDER BY rowid",
                    &[],
                ),
            };
            json!({"store": relative(store), "rows": rows})
        })
        .collect();
    let events = |suffix: &str| -> Vec<Value> {
        rig.events_ending(suffix)
            .iter()
            .map(|event| json!({"subject": event.subject, "headers": event.headers, "body_bytes": event.payload.len()}))
            .collect()
    };
    json!({
        "session_ref": session_ref,
        "engine_sids_from_mc_log": sids,
        "engine_sid_derived_for_session": derived,
        "mc_log_lines_naming_an_engine_sid": log.len(),
        "mc_pass_trace": trace,
        "harness_compaction_setup": setup,
        "advance_notices": events(ADVANCED),
        "view_ready": events(VIEW_READY),
    })
}

/// Whether OpenCode's native marker pair for a cut sits at the cut's logical position:
/// the compaction message and its summary directly after the cut's last message and,
/// when a retained message follows, directly before it, in the order OpenCode 1.18.35
/// loads a session (`time_created`, then `id`). `native` is [`mc_rig::Rig::native_marker`].
fn marker_position(native: &Value, cut_mid: &str, tail_mid: Option<&str>) -> (bool, Value) {
    let named_after_cut = format!("{cut_mid}!");
    let summary = native["markers"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|marker| {
            marker["data"]["parentID"]
                .as_str()
                .is_some_and(|parent| parent.starts_with(&named_after_cut))
        });
    let (Some(summary), Some(database)) = (summary, native["database"].as_str()) else {
        return (
            false,
            json!({"cut_mid": cut_mid, "reason": "no summary answers a compaction message named after the cut", "native": native}),
        );
    };
    let summary_id = summary["id"].as_str().unwrap_or_default();
    let compaction_id = summary["data"]["parentID"].as_str().unwrap_or_default();
    let order = sql_rows(
        Path::new(database),
        "SELECT id, time_created FROM message WHERE session_id = (SELECT session_id FROM message WHERE id = ?1) ORDER BY time_created, id",
        &[summary_id],
    );
    let ids: Vec<&str> = order
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|row| row["id"].as_str())
        .collect();
    let at = |id: &str| ids.iter().position(|candidate| *candidate == id);
    let (cut, compaction, summary_at) = (at(cut_mid), at(compaction_id), at(summary_id));
    let tail = tail_mid.map(at);
    let placed = matches!((cut, compaction, summary_at), (Some(c), Some(m), Some(s)) if m == c + 1 && s == m + 1)
        && tail.is_none_or(|tail| tail.is_some() && tail == summary_at.map(|s| s + 1));
    let around: Vec<&Value> = cut
        .map(|c| {
            order
                .as_array()
                .into_iter()
                .flatten()
                .skip(c.saturating_sub(2))
                .take(7)
                .collect()
        })
        .unwrap_or_default();
    (
        placed,
        json!({"cut_mid": cut_mid, "compaction_mid": compaction_id, "summary_mid": summary_id, "tail_mid": tail_mid,
               "load_order_positions": {"cut": cut, "compaction": compaction, "summary": summary_at, "tail": tail},
               "session_messages": ids.len(), "around_cut": around}),
    )
}

#[test]
fn marker_position_requires_the_pair_between_the_cut_and_its_tail() {
    let dir = tempfile::tempdir().unwrap();
    let database = dir.path().join("opencode.db");
    let write = |rows: &[(&str, i64)]| {
        let conn = rusqlite::Connection::open(&database).unwrap();
        conn.execute_batch("DROP TABLE IF EXISTS message; CREATE TABLE message(id TEXT, session_id TEXT, time_created INTEGER, data TEXT);").unwrap();
        for (id, created) in rows {
            conn.execute(
                "INSERT INTO message VALUES(?1,'ses',?2,'{}')",
                rusqlite::params![id, created],
            )
            .unwrap();
        }
    };
    let native = json!({"database": database.display().to_string(), "markers": [
        {"id": "msg_b!thalamus-cut-lin-1", "data": {"parentID": "msg_b!thalamus-cut-lin-0", "summary": true}}
    ]});
    let placed = [
        ("msg_a", 5),
        ("msg_b", 10),
        ("msg_b!thalamus-cut-lin-0", 10),
        ("msg_b!thalamus-cut-lin-1", 10),
        ("msg_c", 11),
    ];
    write(&placed);
    assert!(marker_position(&native, "msg_b", Some("msg_c")).0);
    assert!(marker_position(&native, "msg_b", None).0);
    // The marker written at its write time, after the retained tail.
    let mut late = placed;
    late[2].1 = 12;
    late[3].1 = 12;
    write(&late);
    assert!(!marker_position(&native, "msg_b", Some("msg_c")).0);
    // A pair named after another message.
    write(&placed);
    assert!(!marker_position(&native, "msg_a", Some("msg_b")).0);
    // A tail the session does not hold.
    assert!(!marker_position(&native, "msg_b", Some("msg_x")).0);
}

/// Copy the run's evidence with private paths and account keys replaced.
fn write_evidence(
    out: &Path,
    label: &str,
    rig: &mc_rig::Rig,
    model: &mc_model::Model,
    report: &Report,
) {
    std::fs::create_dir_all(out).unwrap();
    let home = std::env::var("HOME").unwrap_or_default();
    let root = rig.root.display().to_string();
    let account = rig.account.lock().unwrap().clone().unwrap_or_default();
    let scrub = |text: &str| {
        let mut text = text.replace(&root, "<run>");
        if !account.is_empty() {
            text = text.replace(&account, "<acct>");
        }
        if !home.is_empty() {
            text = text.replace(&home, "~");
        }
        text
    };
    std::fs::write(
        out.join(format!("{label}-report.md")),
        scrub(&report.render(label)),
    )
    .unwrap();
    // Model requests: sizes only, never the text the model read.
    let requests: Vec<Value> = model
        .seen()
        .iter()
        .map(|s| json!({"model": s.model, "tools": s.tools, "max_tokens": s.max_tokens, "messages": s.message_count, "input_tokens": s.input_tokens, "refused_as_too_long": s.overflowed, "historian_chunk": s.historian.map(|c| [c.start, c.end])}))
        .collect();
    std::fs::write(
        out.join(format!("{label}-model-requests.json")),
        serde_json::to_vec_pretty(&requests).unwrap(),
    )
    .unwrap();
    // Bus events: subjects and headers, never bodies.
    let events: Vec<Value> = rig
        .events
        .lock()
        .unwrap()
        .iter()
        .map(|e| {
            json!({"subject": scrub(&e.subject), "headers": e.headers.iter().map(|(k, v)| (k.clone(), scrub(&scrub_header(k, v)))).collect::<BTreeMap<_, _>>(), "body_bytes": e.payload.len()})
        })
        .collect();
    std::fs::write(
        out.join(format!("{label}-bus-events.json")),
        serde_json::to_vec_pretty(&events).unwrap(),
    )
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires CK_SUBC_BIN, CK_BUS_BIN, CK_MC_BIN, CK_MC_CONTEXT_FIXTURE, THALAMUS_OPENCODE_BINS, nats-server and MC_LIVE_EVIDENCE; see README"]
async fn live_compaction_with_magic_context() {
    let out = PathBuf::from(
        std::env::var_os("MC_LIVE_EVIDENCE").expect("set MC_LIVE_EVIDENCE to a durable folder"),
    );
    let binaries: Vec<PathBuf> = std::env::var("THALAMUS_OPENCODE_BINS")
        .expect("set THALAMUS_OPENCODE_BINS to label=path pairs separated by ':'")
        .split(':')
        .map(PathBuf::from)
        .collect();
    let scratch = std::env::var_os("THALAMUS_CONFORMANCE_SCRATCH")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".scratch"));
    crash::private_dir(&scratch).unwrap();
    let mut failures = Vec::new();
    for (index, opencode) in binaries.into_iter().enumerate() {
        let label = format!("opencode-{index}");
        let inputs = mc_rig::Inputs::from_env(opencode);
        let run = tempfile::Builder::new()
            .prefix("mc-live-")
            .tempdir_in(&scratch)
            .unwrap();
        let model = mc_model::Model::start(WINDOW);
        model
            .shared
            .lock()
            .unwrap()
            .windows
            .insert(mc_rig::HISTORIAN_MODEL.into(), mc_rig::HISTORIAN_WINDOW);
        let rig = mc_rig::Rig::start(
            inputs,
            &run.path().join("stack"),
            &model.address,
            WINDOW,
            OUTPUT,
        )
        .await;
        let mut report = Report::default();
        let outcome = tokio::time::timeout(
            Duration::from_secs(1_800),
            scenario(&rig, &model, &mut report),
        )
        .await;
        if outcome.is_err() {
            report.step("the scenario timed out");
        }
        // Read the stores before the rig stops: the Linux driver prints this file at
        // the end of the job, after which the private run folder is deleted.
        std::fs::create_dir_all(&out).unwrap();
        std::fs::write(
            out.join(format!("{label}-runtime-rows.json")),
            serde_json::to_vec_pretty(&export_runtime_rows(&rig)).unwrap(),
        )
        .unwrap();
        write_evidence(&out, &label, &rig, &model, &report);
        rig.stop();
        // The private run folder (logs, stores) is kept for diagnosis; it is never
        // copied into the evidence, which may only hold the probe's own text.
        let kept = run.keep();
        eprintln!("{label}: private run folder {}", kept.display());
        if outcome.is_err() || report.failed() {
            failures.push(format!("{label}: kept {}", kept.display()));
        }
    }
    assert!(
        failures.is_empty(),
        "live compaction run failed: {failures:?}"
    );
}

/// Warnings and errors from the harness module's log, the head's own OpenCode log and
/// Magic Context's log, printed when the head's turn doesn't complete.
fn print_head_diagnostics(rig: &mc_rig::Rig, head: &Path) {
    fn logs(dir: &Path, out: &mut Vec<PathBuf>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                logs(&path, out);
            } else if path.extension().is_some_and(|e| e == "log") {
                out.push(path);
            }
        }
    }
    let mut files = Vec::new();
    logs(
        &rig.root.join("data/cortexkit/thalamus-harness/logs"),
        &mut files,
    );
    logs(&head.join("data/opencode/log"), &mut files);
    for file in files {
        let text = std::fs::read_to_string(&file).unwrap_or_default();
        let lines: Vec<&str> = text
            .lines()
            .filter(|line| {
                line.contains("WARN") || line.contains("ERROR") || line.contains("error")
            })
            .collect();
        eprintln!("diagnostics {} ({} lines):", file.display(), lines.len());
        for line in lines.iter().rev().take(40).rev() {
            eprintln!("  {}", line.chars().take(400).collect::<String>());
        }
    }
    for needle in ["setup", "Setup", "refus", "error"] {
        for line in rig.mc_log_lines(needle).into_iter().rev().take(15) {
            eprintln!(
                "ck-mc {needle}: {}",
                line.chars().take(400).collect::<String>()
            );
        }
    }
}

/// A head that standalone Magic Context (its OpenCode plugin) already compacted moves to
/// compaction through this runner (ck-mc's `offline move-session`) and starts on it,
/// end to end. Magic Context's fixture holds standalone state for one
/// session (40 tags, one summary through its marker). OpenCode's own `opencode import`
/// writes that session, Magic Context's real `offline move-session` moves it, and the
/// runner then starts the head from its copied database, as `harness.host_start` does
/// for a real head. The first read must start at the marker (Magic Context's cut) and
/// number the first counted part after the move's checkpoint.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the live-compaction inputs plus MC_MOVE_SEED; see README"]
async fn live_head_move_with_magic_context() {
    const NATIVE: &str = "ses_0a1b2c3d4ffeHeadSeedTest01";
    const CUT: &str = "msg_0a1b2c3d3001HeadMarker0001";
    const SUMMARY: &str = "msg_0a1b2c3d4001HeadSummary001";
    const CHECKPOINT: u64 = 40;
    let seed = PathBuf::from(
        std::env::var_os("MC_MOVE_SEED")
            .expect("set MC_MOVE_SEED to Magic Context's fixture folder"),
    );
    for (file, sha256) in [
        (
            "context.db",
            "074df20272b2ec3bce5e5f28bc45a0068df0f7e0fdc12b0f5b51ae41bd3bf61b",
        ),
        (
            "store.db",
            "0492df263daf354ef45cf81b6ec8a6c8ffd067f1ebb5b89f944da155a346b39c",
        ),
        (
            "opencode-session.json",
            "bc39d399f66a2ea4e2a501bb0f3f81f4794d42263db698a581615d8d013a6851",
        ),
    ] {
        assert_eq!(
            mc_rig::sha256_file(&seed.join(file)),
            sha256,
            "unexpected {file}"
        );
    }
    let opencode = PathBuf::from(
        std::env::var("THALAMUS_OPENCODE_BINS")
            .expect("set THALAMUS_OPENCODE_BINS")
            .split(':')
            .next()
            .unwrap(),
    );
    let inputs = mc_rig::Inputs::from_env(opencode.clone());
    let mc = inputs.mc.clone();
    let scratch = std::env::var_os("THALAMUS_CONFORMANCE_SCRATCH")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".scratch"));
    crash::private_dir(&scratch).unwrap();
    let run = tempfile::Builder::new()
        .prefix("mc-move-")
        .tempdir_in(&scratch)
        .unwrap();
    let root = run.path().join("stack");
    mc_rig::Rig::prepare(&root);

    // 1. The person's session, written by OpenCode's own import in the project folder,
    // so the session's directory is the project the route names.
    let person = run.path().join("person");
    for dir in ["home", "config/opencode", "data", "state", "cache", "tmp"] {
        std::fs::create_dir_all(person.join(dir)).unwrap();
    }
    std::fs::write(
        person.join("config/opencode/opencode.json"),
        json!({"autoupdate": false, "compaction": {"auto": false, "prune": false}}).to_string(),
    )
    .unwrap();
    let imported = std::process::Command::new(&opencode)
        .arg("import")
        .arg(seed.join("opencode-session.json"))
        .current_dir(root.join("project"))
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("HOME", person.join("home"))
        .env("XDG_CONFIG_HOME", person.join("config"))
        .env("XDG_DATA_HOME", person.join("data"))
        .env("XDG_STATE_HOME", person.join("state"))
        .env("XDG_CACHE_HOME", person.join("cache"))
        .env("TMPDIR", person.join("tmp"))
        .env("OPENCODE_DISABLE_AUTOUPDATE", "true")
        .env("OPENCODE_DISABLE_PROJECT_CONFIG", "true")
        .env("OPENCODE_DISABLE_DEFAULT_PLUGINS", "true")
        .env("OPENCODE_DISABLE_MODELS_FETCH", "true")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&imported.stdout);
    assert!(
        imported.status.success() && stdout.contains(&format!("Imported session: {NATIVE}")),
        "opencode import failed ({}):\n{stdout}\n{}",
        imported.status,
        String::from_utf8_lossy(&imported.stderr)
    );

    // 2. The head's folder holds a copy of that database, as seeding a head leaves it.
    let head = root
        .join("data/cortexkit/thalamus-harness")
        .join(format!("launch-head-{NATIVE}"));
    let data = head.join("data/opencode");
    std::fs::create_dir_all(&data).unwrap();
    for dir in [
        root.join("data/cortexkit/thalamus-harness"),
        head.clone(),
        head.join("data"),
        data.clone(),
    ] {
        std::fs::set_permissions(&dir, std::os::unix::fs::PermissionsExt::from_mode(0o700))
            .unwrap();
    }
    let source = std::fs::read_dir(person.join("data/opencode"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| {
            let name = path.file_name().unwrap().to_string_lossy();
            name.starts_with("opencode") && name.ends_with(".db")
        })
        .expect("the imported database");
    let head_db = data.join("opencode.db");
    rusqlite::Connection::open(&source)
        .unwrap()
        .execute("VACUUM INTO ?1", [head_db.to_string_lossy().as_ref()])
        .unwrap();

    // 3. Magic Context's own offline move, on copies of its stores, before it starts.
    let moved = run.path().join("mc-move");
    std::fs::create_dir_all(&moved).unwrap();
    for file in ["context.db", "store.db"] {
        std::fs::copy(seed.join(file), moved.join(file)).unwrap();
    }
    let move_out = std::process::Command::new(&mc)
        .args([
            "offline",
            "move-session",
            "--session",
            NATIVE,
            "--opencode-db",
        ])
        .arg(&head_db)
        .arg("--context-db")
        .arg(moved.join("context.db"))
        .arg("--store-db")
        .arg(moved.join("store.db"))
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("HOME", person.join("home"))
        .output()
        .unwrap();
    let move_text = format!(
        "{}{}",
        String::from_utf8_lossy(&move_out.stdout),
        String::from_utf8_lossy(&move_out.stderr)
    );
    eprintln!("move: {move_text}");
    assert!(
        move_out.status.success()
            && move_text.contains("SESSION MOVED")
            && move_text.contains(&format!("checkpoint={CHECKPOINT}"))
            && move_text.contains(&format!("cut={CUT}")),
        "the offline move failed: {move_text}"
    );

    // 4. The stack on the moved stores, and the head started and adopted as core does.
    let model = mc_model::Model::start(WINDOW);
    model
        .shared
        .lock()
        .unwrap()
        .windows
        .insert(mc_rig::HISTORIAN_MODEL.into(), mc_rig::HISTORIAN_WINDOW);
    let rig = mc_rig::Rig::start_with(
        inputs,
        &root,
        &model.address,
        WINDOW,
        OUTPUT,
        Some(mc_rig::McStores {
            context: moved.join("context.db"),
            store: moved.join("store.db"),
        }),
    )
    .await;
    let outcome = tokio::time::timeout(Duration::from_secs(900), async {
        rig.wait_for_mc_bus(Duration::from_secs(60))
            .await
            .expect("Magic Context's bus never connected");
        let route = rig.route(NATIVE).await;
        let started = call(
            &route,
            "harness.host_start",
            json!({"send_id": "start", "plan": plan(None), "model": {"provider": "fake", "model": "fake"}}),
        )
        .await
        .expect("host start");
        assert_eq!(started["started"], true, "{started}");
        call(&route, "session.adopt", json!({"send_id": "adopt", "plan": plan(None)}))
            .await
            .expect("adopt");
        let (_, _, status) = turn(&route, "HEAD_TURN after the move", "head-turn", false).await;
        if state_of(&status) != "completed" {
            print_head_diagnostics(&rig, &head);
        }
        assert_eq!(state_of(&status), "completed", "{status:?}");

        // 5. One Setup, a first read from Magic Context's cut, and numbering after the
        // move's checkpoint.
        let session_ref = runner_sessions(&rig)
            .into_iter()
            .next()
            .expect("the head's runner session")
            .0;
        let setups = setup_rows(&rig, &session_ref);
        eprintln!("setups: {setups:?}");
        assert_eq!(setups.len(), 1, "{setups:?}");
        let page = read_all(&route).await.expect("first read");
        let mids: Vec<&str> = page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| entry["mid"].as_str().unwrap_or_default())
            .collect();
        eprintln!("first read: {mids:?}");
        assert_eq!(mids.first(), Some(&CUT), "the window doesn't start at Magic Context's cut");
        assert_eq!(mids.get(1), Some(&SUMMARY), "{mids:?}");
        assert!(
            !mids.iter().any(|mid| mid.starts_with("msg_0a1b2c3d1001") || mid.starts_with("msg_0a1b2c3d2001")),
            "the old turn before the cut is readable: {mids:?}"
        );
        let numbers: Vec<u64> = tags_of(&page)
            .values()
            .filter_map(|(_, tag)| tag.as_deref())
            .filter_map(|tag| tag.trim_matches('§').parse().ok())
            .collect();
        eprintln!("tag numbers: {numbers:?}");
        assert_eq!(
            numbers.iter().min().copied(),
            Some(CHECKPOINT + 1),
            "numbering doesn't continue after the move's checkpoint: {numbers:?}"
        );
        // Magic Context bound its imported summary to this read: it logs the import,
        // clears the pending move from its compaction state, and rewrites the summary
        // in terms of this runner's messages, ending at the cut.
        // It binds on its own first completed read of the session, which follows the
        // turn's change notice, so wait for it rather than checking at once.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(90);
        let imported = loop {
            let imported = rig.mc_log_lines("moved standalone session imported");
            if !imported.is_empty() || std::time::Instant::now() >= deadline {
                break imported;
            }
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        };
        eprintln!("ck-mc import: {imported:?}");
        if imported.is_empty() {
            for needle in ["moved", "standalone", "move", "WARN", "ERROR"] {
                for line in rig.mc_log_lines(needle).into_iter().rev().take(10) {
                    eprintln!("ck-mc {needle}: {}", line.chars().take(400).collect::<String>());
                }
            }
        }
        assert!(!imported.is_empty(), "ck-mc never logged the moved session's import");
        let read_only = rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY;
        let store = rig
            .stores_with("mc_async_compaction")
            .into_iter()
            .next()
            .expect("ck-mc's store");
        let states: Vec<String> = {
            let conn = rusqlite::Connection::open_with_flags(&store, read_only).unwrap();
            let mut query = conn.prepare("SELECT state_json FROM mc_async_compaction").unwrap();
            query.query_map([], |row| row.get(0)).unwrap().map(Result::unwrap).collect()
        };
        for state in &states {
            let state: Value = serde_json::from_str(state).unwrap_or(Value::Null);
            assert!(
                state["standalone_move"]["pending"].is_null(),
                "the move is still pending after the first read: {state}"
            );
        }
        let ends: Vec<String> = {
            let conn = rusqlite::Connection::open_with_flags(
                rig.root.join("data/cortexkit/magic-context/context.db"),
                read_only,
            )
            .unwrap();
            let mut query = conn.prepare("SELECT end_message_id FROM compartments").unwrap();
            query
                .query_map([], |row| row.get::<_, Option<String>>(0))
                .unwrap()
                .filter_map(Result::unwrap)
                .collect()
        };
        eprintln!("compartment ends: {ends:?}");
        assert!(
            ends.iter().any(|end| end == CUT),
            "no summary was bound ending at the cut: {ends:?}"
        );
    })
    .await;
    rig.stop();
    let kept = run.keep();
    eprintln!("private run folder {}", kept.display());
    assert!(outcome.is_ok(), "the head move scenario timed out");
}
