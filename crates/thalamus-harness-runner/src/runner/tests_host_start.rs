//! `harness.host_start` (llm-runner §9.5.1) on the shared runner: what each host's
//! `role.describe` advertises, how a host's launch failure is answered, that a refused
//! start leaves no session behind, and that two identical starts racing converge on one
//! head.
use super::*;
use crate::runner::stand_in::{fixture, owner};
use cortexkit_role_llm_runner::{
    describe::{check_describe, step_hooks},
    host_start::advertises_host_start,
};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

/// A head's start: the worker plan, under a model every stand-in host selects.
fn start(send_id: &str) -> Value {
    json!({"send_id": send_id, "plan": worker_plan(),
        "model": {"provider": "anthropic", "model": "claude-opus-5-5"}})
}

/// Each `role.describe` byte fixture, with the module's version written as `<v>`.
fn recorded(name: &str) -> &'static str {
    match name {
        "opencode2-served" => include_str!("fixtures/describe/opencode2-served.json"),
        "opencode2" => include_str!("fixtures/describe/opencode2.json"),
        "opencode2-cleared" => include_str!("fixtures/describe/opencode2-cleared.json"),
        "pi" => include_str!("fixtures/describe/pi.json"),
        "pi-cleared" => include_str!("fixtures/describe/pi-cleared.json"),
        "claude-code" => include_str!("fixtures/describe/claude-code.json"),
        "antigravity" => include_str!("fixtures/describe/antigravity.json"),
        "fallback" => include_str!("fixtures/describe/fallback.json"),
        "fallback-all-limits" => include_str!("fixtures/describe/fallback-all-limits.json"),
        other => panic!("no recorded describe {other}"),
    }
}

/// `text` with this build's version written as the recordings write it.
fn unversioned(text: &str) -> String {
    text.replace(
        &format!(
            "\"implementation_version\":\"{}\"",
            env!("CARGO_PKG_VERSION")
        ),
        "\"implementation_version\":\"<v>\"",
    )
}

/// Pin the wire bytes with turn notes named either way. The dispatched fixture uses
/// the note switch off; the switch-on bytes are the `-cleared` fixtures.
/// With `THALAMUS_DESCRIBE_PIN_DIR` the answers are written there instead of compared.
#[tokio::test]
async fn every_role_describe_matches_the_pinned_wire_bytes() {
    crate::runner::causes::without_causes_for_test(record_legacy_descriptions()).await;
}

async fn record_legacy_descriptions() {
    let output = std::env::var_os("THALAMUS_DESCRIBE_PIN_DIR").map(std::path::PathBuf::from);
    let f = fixture();
    f.runner.set_turn_system_cleared(false);
    let served = f
        .runner
        .dispatch(&owner(), br#"{"method":"role.describe","params":{}}"#)
        .await
        .unwrap();
    let all_limits = host::RunLimitSupport {
        no_tools: true,
        max_output_tokens: true,
        max_steps: true,
        temperature: true,
    };
    for (name, now) in [
        ("opencode2-served", served),
        ("opencode2", describe_opencode2_with(false).to_string()),
        (
            "opencode2-cleared",
            describe_opencode2_with(true).to_string(),
        ),
        ("pi", describe_pi_with(false).to_string()),
        ("pi-cleared", describe_pi_with(true).to_string()),
        ("claude-code", describe_claude_code().to_string()),
        (
            "antigravity",
            serde_json::to_value(describe_antigravity_contract(true))
                .unwrap()
                .to_string(),
        ),
        ("fallback", describe().to_string()),
        ("fallback-all-limits", describe_with(all_limits).to_string()),
    ] {
        match &output {
            Some(folder) => {
                std::fs::create_dir_all(folder).unwrap();
                std::fs::write(folder.join(format!("{name}.json")), unversioned(&now)).unwrap();
            }
            None => assert_eq!(unversioned(&now), recorded(name), "{name}"),
        }
        check_describe(&serde_json::from_str(&now).unwrap())
            .unwrap_or_else(|error| panic!("{name}'s describe is refused: {error:?}"));
    }
}

#[test]
fn antigravity_describe_declares_its_reader_groups() {
    let value = serde_json::to_value(describe_antigravity_contract(true)).unwrap();
    let describe = check_describe(&value).expect("Antigravity describe is valid");
    assert!(describe.declares(groups::HISTORY_DISPLAY));
    assert!(describe.declares(groups::READ_DISPLAY_FACTS));
    assert!(describe.declares(groups::APP_READERS));
    assert!(describe.declares(groups::CALL_IDENTITY));
    assert!(describe.declares(groups::ADOPT));
    for group in [
        groups::SEND_IDS,
        groups::TAG_READ_HISTORY,
        groups::SEND_PROMOTE,
        groups::STOP_ALL,
        groups::MAX_STEPS,
        groups::SESSION_RETENTION,
        groups::NOTICES,
        groups::CALL_YIELD,
        groups::NOTICE_YIELD,
        groups::ATTACHMENTS,
        groups::MEDIA_REFS,
        groups::TOOL_MEDIA_REFS,
        groups::PLAN_NOTES,
        groups::MAX_OUTPUT_TOKENS,
        groups::NO_TOOLS,
        groups::TURN_DIRECTIVES,
        groups::USER_COMMANDS,
    ] {
        assert!(describe.declares(group), "{group}");
    }
    // A head moved here is started with `harness.host_start` and adopted under its plan.
    let text = value.to_string();
    assert!(
        text.contains(&format!("\"{}\"", ops::SESSION_ADOPT)),
        "{text}"
    );
    assert!(
        text.contains(&format!("\"{HOST_START_EXTENSION}\"")),
        "{text}"
    );
}

/// Every describe body names the same same-runner moves, and only them: a reader takes a
/// declared member as the whole list of what this runner moves.
#[test]
fn every_describe_names_the_moves_between_this_runners_harnesses() {
    use crate::runner::host::{ANTIGRAVITY, CLAUDE_CODE, OPENCODE2};
    use cortexkit_role_llm_runner::harness_move::HarnessPair;

    for description in [
        describe_opencode2(),
        describe_pi(),
        describe_claude_code(),
        serde_json::to_value(describe_antigravity_contract(true)).unwrap(),
        describe(),
    ] {
        let describe = check_describe(&description).expect("the describe is valid");
        assert!(describe.declares(groups::HARNESS_MOVE));
        let member = describe.harness_move.expect("the harness_move member");
        assert!(member.exports.is_empty() && member.imports.is_empty());
        assert_eq!(
            member.within.expect("same-runner pairs"),
            vec![
                HarnessPair::new(OPENCODE2, CLAUDE_CODE),
                HarnessPair::new(CLAUDE_CODE, OPENCODE2),
                HarnessPair::new(OPENCODE2, ANTIGRAVITY),
                HarnessPair::new(CLAUDE_CODE, ANTIGRAVITY),
            ]
        );
    }
}

#[test]
fn tool_versions_is_declared_with_session_change_and_live_events_on_supported_hosts() {
    use cortexkit_role_llm_runner::describe::RoleDescribe;

    for (harness, description, expected) in [
        (crate::runner::host::OPENCODE2, describe_opencode2(), true),
        (crate::runner::host::PI, describe_pi(), true),
        (
            crate::runner::host::CLAUDE_CODE,
            describe_claude_code(),
            true,
        ),
        (
            crate::runner::host::ANTIGRAVITY,
            serde_json::to_value(describe_antigravity_contract(true)).unwrap(),
            true,
        ),
        ("fallback", describe(), false),
    ] {
        check_describe(&description).expect("the describe fails the consumer check");
        let description: RoleDescribe = serde_json::from_value(description).unwrap();
        assert_eq!(
            description.declares(groups::TOOL_VERSIONS),
            expected,
            "{harness}"
        );
        if expected {
            for required in [groups::SESSION_CHANGE, groups::LIVE_EVENTS] {
                assert!(description.declares(required), "{harness} needs {required}");
            }
        }
    }
}

/// A host's describe advertises `harness.host_start` exactly when the runner serves the
/// op to its sessions: OpenCode 2, Claude Code and the fallback description do, Pi heads
/// (started by their own Pi attaching) don't. Every host serves `pre_user` hooks.
#[test]
fn a_describe_advertises_host_start_exactly_when_its_harness_serves_it() {
    let f = fixture();
    let all_limits = host::RunLimitSupport {
        no_tools: true,
        max_output_tokens: true,
        max_steps: true,
        temperature: true,
    };
    for (harness, describe) in [
        (
            crate::runner::host::OPENCODE2,
            describe_opencode2_with(false),
        ),
        (
            crate::runner::host::OPENCODE2,
            describe_opencode2_with(true),
        ),
        (crate::runner::host::CLAUDE_CODE, describe_claude_code()),
        (crate::runner::host::PI, describe_pi_with(false)),
        (crate::runner::host::PI, describe_pi_with(true)),
        ("another-harness", describe()),
        ("another-harness", describe_with(all_limits)),
    ] {
        let checked = check_describe(&describe)
            .unwrap_or_else(|error| panic!("{harness}'s describe is refused: {error:?}"));
        let served = serves(HOST_START_EXTENSION, None)
            && f.runner.serves_method(harness, HOST_START_EXTENSION);
        assert_eq!(advertises_host_start(&checked), served, "{harness}");
        assert_eq!(served, harness != crate::runner::host::PI, "{harness}");
        assert!(
            checked.serves_step_hooks([
                step_hooks::PRE_USER,
                step_hooks::PRE_TOOL,
                step_hooks::POST_TOOL
            ]),
            "{harness}"
        );
    }
}

/// A Pi head is never started with `harness.host_start`: the op is refused by name, and
/// nothing is recorded or launched.
#[tokio::test]
async fn a_pi_head_refuses_host_start_and_records_nothing() {
    let f = fixture();
    let mut binding = owner();
    binding.identity = BindIdentity::new(crate::runner::host::PI, "pi-head");
    let refusal = f
        .call(&binding, HOST_START_EXTENSION, start("start"))
        .await
        .unwrap_err();
    assert_eq!(refusal.code, errors::INVALID_PARAMS);
    assert_eq!(refusal.detail, Some(json!({"field": "method"})));
    assert_eq!(
        serde_json::to_string(&refusal).unwrap(),
        r#"{"code":"invalid_params","message":"pi doesn't serve harness.host_start","detail":{"field":"method"}}"#
    );
    assert!(f
        .runner
        .session(&binding.session_ref().unwrap())
        .unwrap()
        .is_none());
    assert!(f.host.launches.lock().unwrap().is_empty());
}

/// A host's launch failure reaches the caller under a contract code, never the host's
/// own: an operator fault as `host_unavailable`, anything else as `transient`, the
/// host's code in `detail.host_error`. Nothing is recorded, and the same start succeeds
/// once the host can launch.
#[tokio::test]
async fn a_launch_failure_is_answered_under_a_contract_code_and_records_nothing() {
    for (host_code, code) in [
        ("host_version_unsupported", errors::HOST_UNAVAILABLE),
        ("host_configuration_invalid", errors::HOST_UNAVAILABLE),
        ("host_platform_unsupported", errors::HOST_UNAVAILABLE),
        ("host_executable_missing", errors::HOST_UNAVAILABLE),
        ("host_unavailable", errors::TRANSIENT),
        ("resume_unsupported", errors::TRANSIENT),
        ("a_code_no_runner_knows", errors::TRANSIENT),
    ] {
        let f = fixture();
        let binding = owner();
        *f.host.refuse.lock().unwrap() =
            Some(json!({"ok": false, "error": host_code, "message": "the host says no"}));
        let refusal = f
            .call(&binding, HOST_START_EXTENSION, start("start"))
            .await
            .unwrap_err();
        assert_eq!(refusal.code, code, "{host_code}");
        assert_eq!(
            refusal.detail,
            Some(json!({"host_error": host_code})),
            "{host_code}"
        );
        assert!(
            f.runner
                .session(&binding.session_ref().unwrap())
                .unwrap()
                .is_none(),
            "{host_code}: the refused start recorded a session"
        );
        let started = f
            .call(&binding, HOST_START_EXTENSION, start("start"))
            .await
            .unwrap();
        assert_eq!(started["started"], true, "{host_code}");
    }
}

/// A start refused after its host launched a session for it (here, the host couldn't
/// declare the session) deletes that session: neither a runner record nor a host
/// session is left, and the next start of the same session starts it afresh.
#[tokio::test]
async fn a_start_refused_after_its_host_launched_deletes_the_session_it_created() {
    let f = fixture();
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    *f.host.refuse_record.lock().unwrap() = Some("the roots file can't be written".into());
    let refusal = f
        .call(&binding, HOST_START_EXTENSION, start("start"))
        .await
        .unwrap_err();
    assert_eq!(refusal.code, errors::TRANSIENT);
    assert_eq!(
        f.host.launches.lock().unwrap().len(),
        1,
        "the host launched"
    );
    assert!(
        f.host.session(|session| session.deleted),
        "the launched host session was left behind"
    );
    assert!(f.runner.session(&reference).unwrap().is_none());

    let started = f
        .call(&binding, HOST_START_EXTENSION, start("start"))
        .await
        .unwrap();
    assert_eq!(started["started"], true);
    assert!(!f.host.session(|session| session.deleted));
    assert_eq!(
        f.runner
            .session(&reference)
            .unwrap()
            .unwrap()
            .host
            .unwrap()
            .id
            .0,
        f.host.only()
    );
}

/// A refused start leaves a host session the launch found (a head moved in with its
/// history) as it was: its history isn't the runner's to erase.
#[tokio::test]
async fn a_start_refused_after_launch_leaves_a_session_its_host_found() {
    let f = fixture();
    let binding = owner();
    f.host.found.store(true, Ordering::SeqCst);
    *f.host.refuse_record.lock().unwrap() = Some("the roots file can't be written".into());
    f.call(&binding, HOST_START_EXTENSION, start("start"))
        .await
        .unwrap_err();
    assert_eq!(
        f.host.launches.lock().unwrap().len(),
        1,
        "the host launched"
    );
    assert!(
        !f.host.session(|session| session.deleted),
        "a session the host found was deleted"
    );
    assert!(f
        .runner
        .session(&binding.session_ref().unwrap())
        .unwrap()
        .is_none());
}

/// Two identical starts under one `send_id`, the second sent while the first still
/// waits on its plan's catalog, converge on one head: both answer the same reply, and
/// the host launched one session.
#[tokio::test]
async fn two_identical_starts_racing_converge_on_one_head() {
    let f = fixture();
    let binding = owner();
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *f.provider.catalog_gate.lock().unwrap() = Some(gate.clone());
    let second_sent = AtomicBool::new(false);
    let fetching = || f.provider.catalog_waits.load(Ordering::SeqCst);
    let first = f.call(&binding, HOST_START_EXTENSION, start("start"));
    let second = async {
        while fetching() == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        second_sent.store(true, Ordering::SeqCst);
        f.call(&binding, HOST_START_EXTENSION, start("start")).await
    };
    let release = async {
        while !second_sent.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // The second start gets as far as it can while the first still fetches.
        tokio::time::sleep(Duration::from_millis(300)).await;
        gate.add_permits(1_000);
    };
    let (first, second, ()) = tokio::time::timeout(Duration::from_secs(60), async {
        tokio::join!(first, second, release)
    })
    .await
    .expect("both starts answered");
    let first = first.expect("the first start");
    let second = second.expect("the second start");
    assert_eq!(first["started"], true, "{first}");
    assert!(first["applied_plan_digest"]
        .as_str()
        .is_some_and(|d| !d.is_empty()));
    assert_eq!(second, first, "the racing starts answered differently");
    assert_eq!(
        f.host.launches.lock().unwrap().len(),
        1,
        "the racing start launched a second host session"
    );
    let head = f
        .runner
        .session(&binding.session_ref().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(head.host.unwrap().id.0, f.host.only());
}

/// A relaunch at restart refused for a fault only an operator can fix (each host code
/// for one) parks its session at once, instead of being retried: a read answers from the
/// store without waiting on the host, and the session's next send tries the relaunch
/// again.
#[tokio::test]
async fn a_relaunch_refused_for_an_operator_fault_parks_its_session_at_once() {
    for host_code in super::super::send::OPERATOR_FAULTS {
        let mut f = fixture();
        let binding = owner();
        let reference = binding.session_ref().unwrap();
        f.call(&binding, "session.send", send("work on it", "first"))
            .await
            .unwrap();
        f.host.forget();
        f.restart();
        let refused = json!({"ok": false, "error": host_code, "message": "the host says no"});
        *f.host.refuse.lock().unwrap() = Some(refused.clone());
        let _ = f.runner.recover().await;
        assert!(
            f.host.refuse.lock().unwrap().is_none(),
            "{host_code}: recovery didn't try the relaunch"
        );
        // The host still can't start: a read that tried the relaunch again would be
        // refused the same way.
        *f.host.refuse.lock().unwrap() = Some(refused);
        tokio::time::timeout(
            Duration::from_secs(5),
            f.call(&binding, "session.head", json!({})),
        )
        .await
        .unwrap_or_else(|_| panic!("{host_code}: the read waited on the host"))
        .unwrap();
        let session = f.runner.session(&reference).unwrap().unwrap();
        assert!(session.parked, "{host_code}: the session wasn't parked");
        assert_eq!(session.relaunch_failure.as_deref(), Some(*host_code));
        // Once the operator fixed the host, the next send relaunches it.
        f.host.refuse.lock().unwrap().take();
        let launches = f.host.launches.lock().unwrap().len();
        f.call(&binding, "session.send", send("go on", "second"))
            .await
            .unwrap();
        assert_eq!(
            f.host.launches.lock().unwrap().len(),
            launches + 1,
            "{host_code}: the next send didn't try the relaunch again"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn recovery_retries_a_transient_relaunch_failure_after_backoff() {
    let mut f = fixture();
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    f.call(&binding, "session.send", send("work on it", "first"))
        .await
        .unwrap();
    f.host.forget();
    f.restart();

    let refusal = json!({"error": "pi_start_failed"});
    *f.host.refuse.lock().unwrap() = Some(refusal.clone());
    f.runner.recover().await.unwrap();
    let retry = &f.runner.recovery_status()["pending"][0];
    assert_eq!(retry["session_ref"], reference);
    assert_eq!(retry["last_error"], "pi_start_failed");
    assert_eq!(retry["attempts"], 1);

    *f.host.refuse.lock().unwrap() = Some(refusal);
    f.runner.sweep().await;
    assert!(f.host.refuse.lock().unwrap().is_some());
    tokio::time::advance(Duration::from_secs(5)).await;
    f.runner.sweep().await;
    assert!(f.host.refuse.lock().unwrap().is_none());
    assert_eq!(f.runner.recovery_status()["pending"][0]["attempts"], 2);

    tokio::time::advance(Duration::from_secs(10)).await;
    f.runner.sweep().await;
    assert_eq!(f.runner.recovery_status()["pending"], json!([]));
    assert!(f.runner.recovery_ready(&reference).is_ok());
}

/// A chat whose recovery failed only because its host was out of reach is recovered at the
/// next sweep once the host answers, not at the end of its backoff. Another failure keeps
/// its backoff: the host answering says nothing about it.
#[tokio::test(start_paused = true)]
async fn recovery_goes_on_at_once_when_an_unreachable_host_is_back() {
    for (failure, at_once) in [(host::HOST_UNKNOWN, true), ("pi_start_failed", false)] {
        let mut f = fixture();
        let binding = owner();
        let reference = binding.session_ref().unwrap();
        f.call(&binding, "session.send", send("work on it", "first"))
            .await
            .unwrap();
        f.host.forget();
        f.restart();
        *f.host.refuse.lock().unwrap() = Some(json!({"error": failure}));
        f.runner.recover().await.unwrap();
        assert_eq!(
            f.runner.recovery_status()["pending"][0]["last_error"],
            failure
        );

        f.runner.host_reachable_again();
        f.runner.sweep().await;
        assert_eq!(
            f.runner.recovery_ready(&reference).is_ok(),
            at_once,
            "{failure}"
        );
    }
}

#[tokio::test]
async fn background_recovery_scans_at_start_and_explicit_recovery_scans_again() {
    let mut f = fixture();
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    f.call(&binding, "session.send", send("work on it", "first"))
        .await
        .unwrap();
    f.restart();

    let resumes = || {
        f.store
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT count(*) FROM harness_runner_event
                     WHERE session_ref=?1 AND json_extract(event,'$.event')='resume'",
                    [&reference],
                    |row| row.get::<_, i64>(0),
                )
            })
            .unwrap()
    };
    assert_eq!(f.runner.recovery_status()["scanning"], false);
    assert_eq!(resumes(), 0);

    let background = f.runner.background_recovery();
    assert_eq!(f.runner.recovery_status()["scanning"], true);
    assert!(f.runner.recovery_ready(&reference).is_err());
    background.await;
    assert_eq!(resumes(), 1);
    assert!(f.runner.recovery_ready(&reference).is_ok());

    f.runner.recover().await.unwrap();
    assert_eq!(resumes(), 2);
    assert!(f.runner.recovery_ready(&reference).is_ok());
}
