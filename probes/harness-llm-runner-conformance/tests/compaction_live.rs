//! The first live run of Magic Context's asynchronous compaction against the OpenCode 1
//! runner: real OpenCode 1.18.35 (each binary named in `THALAMUS_OPENCODE_BINS`), the
//! harness module under test, Magic Context's staged test build, a private daemon and
//! a private NATS bus with ck-bus. The model is a loopback fake that reports about four
//! bytes per input token. See this workspace's README for the inputs.
//!
//! It drives Setup, several tagged turns with advance notices, a view applied at a
//! step boundary, a ceiling wait pushed past the window with filler, one provider
//! overflow, and a harness module restart mid-session whose unpublished notice is
//! republished under the same sequence number. It reports each point of the live
//! attach checklist as passed, failed or not exercised, with the evidence the run
//! observed, into a scrubbed evidence folder (`MC_LIVE_EVIDENCE`).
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

/// A role op's answer: the response's `result` (or the whole body), or the refusal.
async fn call(route: &route::Route, method: &str, params: Value) -> Result<Value, Value> {
    match route.request(method, params).await {
        Ok(Reply::Response(value)) => Ok(value.get("result").cloned().unwrap_or(value)),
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

async fn read_all(route: &route::Route) -> Result<Value, Value> {
    call(
        route,
        "session.read",
        json!({"from_ordinal": 0, "limit": 1000}),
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

    // One provider overflow: the model refuses the next request as too long. The
    // runner records what the provider stated and holds its next step for a view
    // newer than the one that overflowed.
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
        let applied = rig.query("SELECT version FROM runner_compaction_applied");
        if let Some(version) = applied
            .first()
            .and_then(|row| row[0].as_str())
            .map(str::to_owned)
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
    let sent_over = model.seen()[before..]
        .iter()
        .any(|s| s.input_tokens > WINDOW);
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
            "a prompt above the {WINDOW}-token window: the run reported an active `context_ceiling_wait` ({waited}) and ended `{}` with detail {detail} after {}s; no request over the window reached the model: {}",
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
            "notices after the view applied report `applied_view_version` {:?}; the view carried no cut, so no native marker was due",
            reporting
        ),
    );
    if let Some(version) = &applied_after {
        report.mark(
            7,
            if reporting.iter().filter(|v| *v == version).count() >= 2 { Outcome::Passed } else { Outcome::Failed },
            "the applied version is reported on every later notice (at least twice); refusal, deferral, companion, revert and marker facts were not exercised",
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
    unsafe {
        libc::kill(rig.bus.pid() as i32, libc::SIGSTOP);
    }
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
    unsafe {
        libc::kill(rig.bus.pid() as i32, libc::SIGCONT);
    }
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
    report.mark(
        10,
        Outcome::NotExercised,
        format!(
            "no historian or dreamer child session was observed; the fake model served {} requests, all for the probe's own turns",
            model.seen().len()
        ),
    );

    // Reads never change bytes once served.
    // The module restarted: the first session's route is opened again.
    let route = rig.route(SESSION).await;
    if let (Some(first), Ok(last)) = (first_page, read_all(&route).await) {
        let earlier: Vec<_> = first["messages"].as_array().cloned().unwrap_or_default();
        let later: Vec<_> = last["messages"].as_array().cloned().unwrap_or_default();
        let same_lineage = first["lineage_id"] == last["lineage_id"];
        let stable = earlier.iter().all(|entry| {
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
            if stable && !markers { Outcome::Passed } else { Outcome::Failed },
            format!(
                "re-read at the end ({} entries, same lineage: {same_lineage}): every entry first served is byte-identical at its ordinal: {stable}; native compaction markers served: {markers}",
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
        .map(|s| json!({"messages": s.message_count, "input_tokens": s.input_tokens, "refused_as_too_long": s.overflowed}))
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
    let scratch = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".scratch");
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
