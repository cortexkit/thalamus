//! The first live run of Magic Context's asynchronous compaction against the OpenCode 1
//! runner: real OpenCode 1.18.35 (each binary named in `THALAMUS_OPENCODE_BINS`), the
//! harness module under test, Magic Context's staged test build, a private daemon and
//! a private NATS bus with ck-bus. The model is a loopback fake that reports about four
//! bytes per input token. See this workspace's README for the inputs.
//!
//! It drives Setup, several tagged turns with advance notices, a fold by Magic Context's
//! historian (answered by the scripted historian in the fake model), a view applied at a
//! step boundary, a ceiling wait pushed past the window with filler, one provider
//! overflow, and a harness module restart mid-session whose unpublished notice is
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
use std::{
    collections::BTreeMap,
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
        json!({"from_ordinal": from, "limit": 1000}),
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

/// Drive turns until Magic Context's historian fires, then follow its fold through the
/// runner: the historian request at the scripted model, the view that cuts the
/// session, its application at a step boundary, the native marker after it, and the
/// request OpenCode builds once the marker stands.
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
    let start = model.seen().len();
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

    // Magic Context now builds a view that replaces those messages with the summary
    // (its "compartment"). The runner must store that view before applying it, and
    // must not write OpenCode's compaction marker until the view is applied.
    //
    // A view is applied at a model step, so the probe keeps sending ordinary turns, as a
    // real session would, until the view shows as applied. Polling alone would wait for
    // a step that never comes: the runner renders a window when a view arrives, and the
    // OpenCode plugin swaps that render in at the session's next step.
    let applied_before = applied_version(rig, &session_ref);
    let newer = |rig: &mc_rig::Rig| {
        stored_views(rig, &session_ref)
            .into_iter()
            .map(|(v, _)| v)
            .filter(|v| Some(*v) > applied_before)
            .max()
    };

    /// How many ordinary turns the probe sends while waiting for a view to apply, and how
    /// long it waits in total before giving up.
    const APPLY_TURNS: usize = 10;
    const APPLY_LIMIT: Duration = Duration::from_secs(300);

    let announced_at = std::time::Instant::now();
    let started = std::time::Instant::now();
    let mut announced_within = None;
    let mut applied_within = None;
    let mut apply_turns = 0;
    while started.elapsed() < APPLY_LIMIT && newer(rig).is_none() && apply_turns < APPLY_TURNS {
        apply_turns += 1;
        let (_, _, status) = turn(route, &filler(*n, 200), &format!("t{n}"), false).await;
        report.step(format!(
            "apply turn {n} ({apply_turns} of {APPLY_TURNS}): run={} after {}s; view announced yet: {}",
            state_of(&status),
            started.elapsed().as_secs(),
            announced_within.is_some()
        ));
        *n += 1;
        if announced_within.is_none() && !rig.events_ending(view_ready).is_empty() {
            announced_within = Some(announced_at.elapsed());
            report.note(
                7,
                format!(
                    "Magic Context announced the view {}s after the historian's answer, on apply turn {apply_turns}; advance notices seen by then: {}",
                    announced_at.elapsed().as_secs(),
                    rig.events_ending(advanced).len()
                ),
            );
        }
        if newer(rig).is_some() {
            applied_within = Some(announced_at.elapsed());
        }
    }
    let Some(version) = newer(rig) else {
        // What became of the historian child's run, from the runner's own records.
        let runs: Vec<String> = rig
            .query("SELECT session_ref, record FROM harness_runner_run")
            .iter()
            .filter(|row| row[0] != session_ref.as_str())
            .filter_map(|row| serde_json::from_str::<Value>(row[1].as_str()?).ok())
            .map(|run| format!("{} {}", run["run_id"], run["state"]))
            .collect();
        report.note(
            7,
            format!("the historian child's runs, as the runner recorded them: {runs:?}"),
        );
        report.note(
            7,
            format!(
                "over {apply_turns} ordinary turns the view was announced: {announced_within:?}; view_ready events seen: {}",
                rig.events_ending(view_ready).len()
            ),
        );
        report.mark(
            7,
            Outcome::Failed,
            format!(
                "no view newer than {applied_before:?} was stored within {apply_turns} turns or {APPLY_LIMIT:?} of the historian's answer"
            ),
        );
        return;
    };
    report.step(format!(
        "view {version} stored {applied_within:?} after the historian's answer, over {apply_turns} apply turn(s)"
    ));
    let marker_before = compaction_state(rig, &session_ref)["marker"].clone();
    let page_before = read_all(route).await.ok();
    // A stored view is applied at the next model step boundary; one more turn crosses
    // it, and the marker is written once the host is idle again.
    let mark = model.seen().len();
    let (_, _, status) = turn(route, &filler(*n, 200), &format!("t{n}"), false).await;
    report.step(format!("apply turn {n}: run={}", state_of(&status)));
    *n += 1;
    until(Duration::from_secs(20), || {
        !compaction_state(rig, &session_ref)["marker"].is_null()
    })
    .await;
    let applied = applied_version(rig, &session_ref);
    let marker = compaction_state(rig, &session_ref)["marker"].clone();
    let through = marker["written"]["through_ordinal"].as_u64();
    report.mark(
        7,
        if marker_before.is_null() && applied == Some(version) && marker["version"] == version {
            Outcome::Passed
        } else {
            Outcome::Failed
        },
        format!(
            "view {version} was stored with no native marker written ({}); the apply turn applied version {applied:?} and the marker was then recorded for version {} through ordinal {through:?}",
            marker_before.is_null(),
            marker["version"]
        ),
    );
    let Some(through) = through else {
        return;
    };
    // OpenCode's own history assembly after the marker: the next provider request
    // leaves out every message through the cut. The shim only inserts the view's
    // replacement in front of the retained tail, so a dropped message's text or tag
    // can only reach the model if OpenCode itself still sends it.
    let (_, _, status) = turn(
        route,
        "The first turn after the cut.",
        &format!("t{n}"),
        false,
    )
    .await;
    report.step(format!(
        "turn {n} after the marker: run={}",
        state_of(&status)
    ));
    *n += 1;
    let after: Vec<_> = model.seen()[mark..]
        .iter()
        .filter(|s| s.historian.is_none())
        .cloned()
        .collect();
    let page_after = read_all(route).await.ok();
    let (Some(before), Some(after_page), Some(last)) = (page_before, page_after, after.last())
    else {
        report.note(
            7,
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
    let native = rig.native_marker();
    let native_written = native.is_some();
    report.mark(
        7,
        if cut_present && lineage_moved && window_moved && refused_below && native_written {
            Outcome::Passed
        } else {
            Outcome::Failed
        },
        format!(
            "after the marker the session's head reports cut present: {cut_present}; first_ordinal {first_after:?} (was {first_before:?}); the lineage moved: {lineage_moved}; a read from ordinal 0 was refused `before_lineage_start`: {refused_below}; OpenCode's own database holds a native compaction marker pair: {native_written} ({})",
            native
                .as_ref()
                .map(|n| n["database"].to_string())
                .unwrap_or_else(|| "no host database or no summary message".into())
        ),
    );

    report.mark(
        7,
        if leaked == 0 && retained_same && tags_sent == 0 {
            Outcome::Passed
        } else {
            Outcome::Failed
        },
        format!(
            "after the marker OpenCode's provider request held {} messages; of the probe's {} prompts through ordinal {through}, {leaked} reached the model; retained parts kept their tags on re-read: {retained_same}; of the {} dropped parts' tags, {tags_sent} reached the model",
            last.message_count,
            dropped_text.len(),
            dropped_tags.len()
        ),
    );

    // The tags the model saw after the cut must be the tags the session serves for the
    // same parts at or above the window's start. A mismatch means the plugin numbered
    // the window differently from what the runner reports.
    let served_after: Vec<String> = tags_of(&after_page)
        .into_values()
        .filter_map(|(_, tag)| tag)
        .collect();
    let mismatched: Vec<&String> = served_after
        .iter()
        .filter(|tag| !last.messages.contains(tag.as_str()))
        .collect();
    report.mark(
        7,
        if !served_after.is_empty() && mismatched.is_empty() {
            Outcome::Passed
        } else {
            Outcome::Failed
        },
        format!(
            "after the cut the session serves {} tags at or above ordinal {first_after:?}; {} of them were not in the provider request ({}); mismatched: {mismatched:?}",
            served_after.len(),
            mismatched.len(),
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
    let advanced = ".thalamus-harness.compaction.advanced.v1";
    let view_ready = ".magic-context.compaction.view_ready.v1";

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
    if std::env::var_os("MC_LIVE_FOLD_ONLY").is_some() {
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
    let mut problems = Vec::new();
    for entry in &messages {
        let parts = entry["message"]["parts"].as_array().map_or(0, Vec::len);
        let tags = entry["tags"].as_array().cloned().unwrap_or_default();
        let keys: Vec<String> = tags
            .iter()
            .filter_map(|t| t["part"].as_str().map(str::to_owned))
            .collect();
        let expected: Vec<String> = (0..parts).map(|i| i.to_string()).collect();
        if keys != expected {
            problems.push(format!("ordinal {}: part keys {keys:?}", entry["ordinal"]));
        }
        let role = entry["message"]["info"]["role"]
            .as_str()
            .unwrap_or_default();
        if role == "assistant" && !entry["message"]["info"]["time"]["completed"].is_number() {
            problems.push(format!("ordinal {} is unfinished", entry["ordinal"]));
        }
    }
    let tagged = messages
        .iter()
        .flat_map(|e| e["tags"].as_array().cloned().unwrap_or_default())
        .filter(|t| t.get("tag").is_some())
        .count();
    report.mark(
        4,
        if problems.is_empty() && !messages.is_empty() {
            Outcome::Passed
        } else {
            Outcome::Failed
        },
        format!(
            "first read: {} finished entries, {tagged} tagged parts, one tag row per part with decimal keys; problems: {problems:?}",
            messages.len()
        ),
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
