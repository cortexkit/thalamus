use super::*;
use crate::runner::stand_in::{fixture, owner, Fixture};
use crate::runner::{store::failing_turns::FailedTurn, RunRecord};
use crate::wire::{serve_from, Serving};
use sha2::{Digest, Sha256};
use std::{path::Path, sync::atomic::Ordering, time::Duration};
use subc_protocol::{scope::ScopeAttributes, Flags, Frame, FrameType, Priority};
use subc_transport::write_frame;

/// The time the contract's healthy reply was generated at.
const HEALTHY_AT: u64 = 10_000_000;
/// 2025-12-22 11:07:00 UTC, 67 minutes after the first failure in the sample.
const STUCK_AT: u64 = 1_766_401_620_000;
const MINUTE: u64 = 60_000;

fn stamp(kind: ScopeKind, attributes: ScopeAttributes) -> ScopeStamp {
    let core = Principal::Reserved {
        module_id: "prefrontal-core".into(),
    };
    ScopeStamp::new(core, "caller-scope", 1, kind)
        .with_owner_authorized(true)
        .with_attributes(attributes)
}

fn agent() -> ScopeAttributes {
    ScopeAttributes::new().with_agent_id(Some("watcher".into()))
}

fn basal() -> Principal {
    Principal::Reserved {
        module_id: "basal".into(),
    }
}

/// The scope of an installed flow, which the module that runs flows owns.
fn flow() -> ScopeStamp {
    let mut stamp = stamp(
        ScopeKind::Head,
        ScopeAttributes::new().with_flow_id(Some("stuck-chats".into())),
    );
    stamp.owner = basal();
    stamp
}

/// A module whose health is good, with the runner of `fixture`.
fn healthy(fixture: &Fixture) -> Arc<Health> {
    let health = Health::default();
    health.storage(None);
    health.connected(true);
    health.runner(&fixture.runner);
    Arc::new(health)
}

fn ready(fixture: &Fixture) -> Serving {
    Serving::Ready {
        runner: fixture.runner.clone(),
        events: None,
        restorer: None,
        #[cfg(feature = "test-support")]
        opencode2: None,
    }
}

/// Bind a management route with `stamp` as the daemon does and send `request` on it, through
/// the module's control loop.
async fn ask(
    serving: Serving,
    health: Arc<Health>,
    stamp: Option<&ScopeStamp>,
    request: &str,
) -> Frame {
    let bind = json!({
        "op": "route.bind", "route_channel": 7, "epoch": 1,
        "principal": {"kind": "reserved", "module_id": "basal"},
        "identity": subc_protocol::BindIdentity::new("ck", ""), "scope": stamp,
        "target": {"kind": "management_surface", "module_id": crate::MODULE_ID},
    });
    let (_startup, watched) = tokio::sync::watch::channel(serving);
    let (mut daemon, mut control) = tokio::io::duplex(8192);
    let (tx, mut rx) = tokio::sync::mpsc::channel(8);
    let task = tokio::spawn(async move {
        let drain = crate::drain::Drain::default();
        serve_from(&mut control, &tx, health, watched, &drain, None, None).await
    });
    let mut reply = None;
    for (channel, epoch, body) in [(0, 0, bind.to_string()), (7, 1, request.to_owned())] {
        let frame = Frame::build(
            FrameType::Request,
            Flags::new(false, Priority::Passive, false),
            channel,
            epoch,
            1,
            body.into_bytes(),
        )
        .unwrap();
        write_frame(&mut daemon, &frame).await.unwrap();
        let answer: Frame = tokio::time::timeout(Duration::from_secs(60), rx.recv())
            .await
            .expect("the request wasn't answered")
            .unwrap();
        assert_eq!(answer.header.channel, channel);
        reply = Some(answer);
    }
    drop(daemon);
    task.await.unwrap().unwrap();
    reply.unwrap()
}

fn result(reply: &Frame) -> Value {
    assert_eq!(
        reply.header.ty,
        FrameType::Response,
        "{}",
        String::from_utf8_lossy(&reply.body)
    );
    serde_json::from_slice::<Value>(&reply.body).unwrap()["result"].take()
}

fn vectors() -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("test-vectors/thalamus-diagnostics-findings-v1")
}

fn sample(name: &str) -> String {
    std::fs::read_to_string(vectors().join(name)).unwrap()
}

/// The reply as the contract's samples are written: pretty JSON with a final newline.
fn check_sample(name: &str, reply: &Frame) {
    let reply: Value = serde_json::from_slice(&reply.body).unwrap();
    let actual = format!("{}\n", serde_json::to_string_pretty(&reply).unwrap());
    if std::env::var_os("THALAMUS_RECORD_DIAGNOSTICS_FINDINGS").is_some() {
        println!("{name}: {actual}");
        return;
    }
    assert_eq!(actual, sample(name), "{name}");
}

/// Open an agent's chat and store `turns` as its ended runs: `(run id, error, ended at)`.
async fn chat(f: &Fixture, session: &str, agent: &str, turns: &[(&str, Value, u64)]) {
    let mut binding = owner();
    binding.identity.session = session.into();
    let scope = binding.stamp.as_mut().unwrap();
    scope.scope_ref = format!("scope-{session}");
    scope.kind = ScopeKind::Head;
    scope.owner_authorized = true;
    scope.attributes = ScopeAttributes::new().with_agent_id(Some(agent.into()));
    let reference = binding.session_ref().unwrap();
    let sent = f
        .call(
            &binding,
            "session.send",
            json!({"prompt": "private words", "send_id": "first"}),
        )
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    f.runner
        .store
        .write(&reference, |tx| {
            for (run_id, error, ended_at) in turns {
                let mut run: RunRecord = tx.run(sent["run_id"].as_str().unwrap())?.unwrap();
                run.calls.clear();
                run.run_id = (*run_id).into();
                run.state = "error".into();
                run.error = Some(error.clone());
                run.ended_at = Some(*ended_at);
                tx.put_run_state(run_id, &run)?;
            }
            Ok(())
        })
        .unwrap();
}

#[tokio::test]
async fn a_flow_and_an_agents_route_are_answered_and_a_workers_is_refused() {
    let f = fixture();
    let request = sample("request-empty.json");
    for stamp in [flow(), stamp(ScopeKind::Head, agent())] {
        let reply = ask(ready(&f), healthy(&f), Some(&stamp), &request).await;
        assert_eq!(result(&reply)["findings"], json!([]), "{stamp:?}");
    }
    for stamp in [None, Some(stamp(ScopeKind::Worker, agent()))] {
        let reply = ask(ready(&f), healthy(&f), stamp.as_ref(), &request).await;
        assert_eq!(reply.header.ty, FrameType::Error, "{stamp:?}");
        let refusal: Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(refusal["code"], "caller_forbidden", "{stamp:?}");
    }
}

#[test]
fn only_a_stamp_the_daemon_authorizes_for_an_agent_or_a_flow_is_admitted() {
    let basal = basal();
    let refused = |principal: Option<&Principal>, stamp: ScopeStamp| {
        let (code, _) = admit(principal, Some(&stamp)).expect_err("admitted");
        assert_eq!(code, "caller_forbidden");
    };
    assert!(admit(Some(&basal), Some(&flow())).is_ok());
    // A flow of an agent's own, and a call that a flow makes for one agent out of several.
    for kind in [ScopeKind::Head, ScopeKind::Ephemeral] {
        let mut own = stamp(kind, agent().with_flow_id(Some("stuck-chats".into())));
        own.owner = basal.clone();
        assert!(admit(Some(&basal), Some(&own)).is_ok());
    }
    assert!(admit(Some(&basal), Some(&stamp(ScopeKind::Head, agent()))).is_ok());
    refused(None, flow());
    refused(Some(&Principal::Direct), flow());
    refused(Some(&basal), flow().with_owner_authorized(false));
    let mut foreign = stamp(ScopeKind::Head, agent());
    foreign.owner = basal.clone();
    refused(Some(&basal), foreign);
    refused(
        Some(&basal),
        stamp(
            ScopeKind::Head,
            ScopeAttributes::new().with_flow_id(Some(String::new())),
        ),
    );
    refused(Some(&basal), stamp(ScopeKind::Head, ScopeAttributes::new()));
    refused(
        Some(&basal),
        stamp(ScopeKind::Head, agent().with_run_id(Some("run".into()))),
    );
    refused(Some(&basal), stamp(ScopeKind::Ephemeral, agent()));
}

#[test]
fn the_window_is_checked_and_never_clamped() {
    for (name, window) in [
        ("request-empty.json", DEFAULT_WINDOW_MS),
        ("request-window.json", 60_000),
        ("request-max-window.json", MAX_WINDOW_MS),
    ] {
        let request = sample(name);
        assert!(is_request(request.as_bytes()), "{name}");
        assert_eq!(window_ms(request.as_bytes()), Ok(window), "{name}");
    }
    let asked = |params: &str| {
        window_ms(format!(r#"{{"method":"{OPERATION}","params":{params}}}"#).as_bytes())
    };
    let bare = format!(r#"{{"method":"{OPERATION}"}}"#);
    assert_eq!(window_ms(bare.as_bytes()), Ok(DEFAULT_WINDOW_MS));
    assert_eq!(asked("null"), Ok(DEFAULT_WINDOW_MS));
    assert_eq!(asked(r#"{"window_ms":null}"#), Ok(DEFAULT_WINDOW_MS));
    assert_eq!(asked(r#"{"window_ms":1}"#), Ok(1));
    for params in [
        r#"{"window_ms":0}"#,
        r#"{"window_ms":604800001}"#,
        r#"{"window_ms":-1}"#,
        r#"{"window_ms":"60000"}"#,
        r#"{"window_ms":60000.5}"#,
        r#"{"window":60000}"#,
        "[]",
    ] {
        assert_eq!(asked(params).unwrap_err().0, "invalid_request", "{params}");
    }
}

#[tokio::test]
async fn the_healthy_sample_is_what_the_control_loop_answers() {
    let f = fixture();
    f.clock.store(HEALTHY_AT, Ordering::SeqCst);
    let request = sample("request-empty.json");
    let reply = ask(ready(&f), healthy(&f), Some(&flow()), &request).await;
    check_sample("reply-healthy.json", &reply);
}

#[tokio::test]
async fn the_findings_sample_is_what_the_control_loop_answers() {
    let f = fixture();
    let refused = |cause: &str| {
        json!({"class": "compaction", "provider_code": "compaction_unavailable",
            "message": format!("private words: {cause}")})
    };
    let first = STUCK_AT - 67 * MINUTE;
    let stuck = [
        ("run-1", refused("a"), first),
        ("run-2", refused("b"), first + 20 * MINUTE),
        ("run-3", refused("c"), first + 41 * MINUTE),
    ];
    chat(&f, "stuck", "demo-agent", &stuck).await;
    let unsent = json!({"class": "handover_failed", "message": "private words",
        "provider_code": "provider_error", "cause": "attachment_unreadable"});
    let failing = json!({"class": "transient", "message": "private words",
        "provider_code": "provider_error", "status": 500});
    let failing = [
        ("run-4", unsent, STUCK_AT - 9 * MINUTE),
        ("run-5", failing, STUCK_AT - 2 * MINUTE),
    ];
    chat(&f, "failing", "other-agent", &failing).await;
    f.clock.store(STUCK_AT, Ordering::SeqCst);
    let request = sample("request-empty.json");
    let reply = ask(ready(&f), healthy(&f), Some(&flow()), &request).await;
    let text = String::from_utf8(reply.body.clone()).unwrap();
    assert!(!text.contains("private words"), "{text}");
    check_sample("reply-thalamus-findings.json", &reply);

    // The chats' rows are older than a short window; the module's health is as it is now.
    let short = format!(r#"{{"method":"{OPERATION}","params":{{"window_ms":{MINUTE}}}}}"#);
    let reply = result(&ask(ready(&f), healthy(&f), Some(&flow()), &short).await);
    assert_eq!(reply["window_ms"], MINUTE);
    let findings = reply["findings"].as_array().unwrap();
    assert_eq!(findings.len(), 1, "{findings:?}");
    assert_eq!(findings[0]["check"], "health_degraded");
}

#[test]
fn the_samples_match_their_checksums() {
    let sums = sample("SHA256SUMS");
    let mut names = Vec::new();
    for line in sums.lines() {
        let (sum, name) = line.split_once("  ").unwrap();
        let bytes = std::fs::read(vectors().join(name)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), sum, "{name}");
        names.push(name.to_owned());
    }
    let mut files: Vec<_> = std::fs::read_dir(vectors())
        .unwrap()
        .map(|file| file.unwrap().file_name().into_string().unwrap())
        .filter(|name| name != "SHA256SUMS")
        .collect();
    files.sort();
    names.sort();
    assert_eq!(names, files);
}

/// A start whose store didn't open can't say which chats fail. Its health says what is
/// wrong, and a module that has no runner is never answered as healthy.
#[tokio::test]
async fn without_a_runner_health_alone_is_answered_and_never_an_empty_reply() {
    let request = sample("request-empty.json");
    let health = Health::default();
    health.storage(Some("schema ahead".into()));
    health.connected(true);
    let reply = ask(
        Serving::Unavailable,
        Arc::new(health),
        Some(&flow()),
        &request,
    )
    .await;
    let findings = result(&reply)["findings"].take();
    assert_eq!(findings.as_array().unwrap().len(), 1);
    assert_eq!(findings[0]["samples"], json!([{"detail": "schema ahead"}]));

    let health = Health::default();
    health.storage(None);
    health.connected(true);
    let reply = ask(
        Serving::Unavailable,
        Arc::new(health),
        Some(&flow()),
        &request,
    )
    .await;
    assert_eq!(reply.header.ty, FrameType::Error);
}

fn failing(session: &str, count: u64, newest_ms: u64, never_sent: bool) -> FailingChat {
    FailingChat {
        session_ref: session.into(),
        agent: "a".into(),
        harness: "pi".into(),
        count,
        first_ended_at_ms: 1,
        newest: (0..5)
            .map(|n| FailedTurn {
                run_id: format!("run-{n}"),
                ended_at_ms: newest_ms - n,
                provider_code: Some("c".repeat(64)),
                cause: Some("c".repeat(64)),
                never_sent: never_sent && n == 0,
            })
            .collect(),
    }
}

fn keys(body: &Value) -> Vec<&str> {
    body["result"]["findings"]
        .as_array()
        .unwrap()
        .iter()
        .map(|finding| finding["key"].as_str().unwrap())
        .collect()
}

#[test]
fn a_row_is_reported_until_its_newest_end_is_older_than_the_window() {
    let report = HealthReport::ok();
    let chats = [failing("s", 5, 1_000, false)];
    assert_eq!(keys(&body(&report, &chats, 1_100, 100)), ["s"]);
    assert!(keys(&body(&report, &chats, 1_101, 100)).is_empty());
}

#[test]
fn findings_come_most_severe_first() {
    let health = Health::default();
    health.storage(Some("x".repeat(1_000)));
    let chats = [
        failing("a", 5, 1_000, false),
        failing("b", 9, 1_000, false),
        failing("c", 5, 1_000, true),
        failing("d", 7, 1_000, true),
    ];
    let body = body(&health.health_report(), &chats, 1_000, 1_000);
    assert_eq!(keys(&body), ["d", "c", "health_degraded", "b", "a"]);
    let findings = &body["result"]["findings"];
    let severities: Vec<_> = (0..5).map(|n| &findings[n]["severity"]).collect();
    assert_eq!(severities, ["error", "error", "warn", "warn", "warn"]);
    let detail = findings[2]["samples"][0]["detail"].as_str().unwrap();
    assert_eq!(detail.len(), MAX_DETAIL_CHARS);
}

#[test]
fn the_body_stays_below_its_cap() {
    let chats: Vec<_> = (0..500)
        .map(|n| failing(&format!("session-{n:03}"), 5, 1_000, false))
        .collect();
    let body = body(&HealthReport::ok(), &chats, 1_000, 1_000);
    let bytes = body.to_string().len();
    let kept = keys(&body);
    assert!(bytes < MAX_BODY_BYTES, "{bytes}");
    assert!(
        bytes > MAX_BODY_BYTES - 2_000,
        "only {bytes} bytes were used"
    );
    assert!((1..chats.len()).contains(&kept.len()));
    assert_eq!(kept[0], "session-000");
}
