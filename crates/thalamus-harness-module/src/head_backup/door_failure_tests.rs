//! Representative session-door failures, one per failing stage, driven
//! through the real `LiveClient` over a scripted transport. Each test checks the cause that
//! reaches the log and that the head still stops or retries exactly as it did
//! before the cause was recorded.
use super::*;
use crate::engram_door::{tests::FakeClient, CauseKind, LiveClient, Transport};
use std::{
    collections::BTreeMap,
    fmt::Debug,
    sync::{Arc, Mutex},
    time::Duration,
};
use subc_client_rs::CallError;
use subc_protocol::ErrorBody as FrameError;

/// How the next `session.admit` fails.
enum Script {
    /// The subc call fails. `refusal` stands in for the daemon's route-open
    /// refusal body, which only the client library itself can attach to a
    /// `CallError`. `deliver` lets the bytes reach Engram first, as when a
    /// reply is lost after the append committed.
    Call {
        error: CallError,
        refusal: Option<FrameError>,
        deliver: bool,
    },
    /// Engram answers with these raw reply bytes.
    Reply(&'static [u8]),
}

/// Forwards to the in-memory door, encoding its answers the way Engram's
/// service does, except for one scripted `session.admit` failure.
struct ScriptedTransport {
    inner: FakeClient,
    /// The method whose first call fails as scripted.
    scripted: &'static str,
    script: Mutex<Option<Script>>,
    admits: Arc<Mutex<usize>>,
    deadlines: Arc<Mutex<Vec<(String, Duration)>>>,
    clock: Arc<Mutex<std::time::Instant>>,
}
impl Transport for ScriptedTransport {
    fn send(
        &self,
        body: Vec<u8>,
        timeout: Duration,
    ) -> std::result::Result<Vec<u8>, crate::engram_door::DoorError> {
        let request: Value = serde_json::from_slice(&body).unwrap();
        let method = request["method"].as_str().unwrap();
        self.deadlines
            .lock()
            .unwrap()
            .push((method.to_owned(), timeout));
        let params = request["params"].clone();
        let forward = || match crate::engram_door::Client::call(&self.inner, method, params.clone())
        {
            Ok(result) => Ok(serde_json::to_vec(&json!({ "result": result })).unwrap()),
            // The in-memory door's refusals travel as module error frames.
            Err(error) => Err(crate::engram_door::live_call_failure(
                &CallError::Module(FrameError {
                    code: error.code,
                    message: "refused by the in-memory door".into(),
                    detail: error
                        .expected_offset
                        .map(|offset| json!({ "expectedOffset": offset })),
                }),
                None,
            )),
        };
        if method == "session.admit" {
            *self.admits.lock().unwrap() += 1;
        }
        if method != self.scripted {
            return forward();
        }
        let Some(script) = self.script.lock().unwrap().take() else {
            return forward();
        };
        // Advance the same monotonic clock the client measures around this call,
        // so losing elapsed time is detectable without delaying the transport.
        *self.clock.lock().unwrap() += Duration::from_millis(5);
        match script {
            Script::Call {
                error,
                refusal,
                deliver,
            } => {
                if deliver {
                    forward().unwrap();
                }
                Err(crate::engram_door::live_call_failure(
                    &error,
                    refusal.as_ref(),
                ))
            }
            Script::Reply(bytes) => Ok(bytes.to_vec()),
        }
    }
}

type Fields = BTreeMap<String, String>;

/// Collects `head_backup` info and warning events with their fields as text.
#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<Fields>>>);
impl crate::test_tracing::Capture for Captured {
    fn event(&self, event: &tracing::Event<'_>) {
        struct Visit<'a>(&'a mut Fields);
        impl tracing::field::Visit for Visit<'_> {
            fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                self.0.insert(field.name().into(), value.into());
            }
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn Debug) {
                self.0.insert(field.name().into(), format!("{value:?}"));
            }
        }
        let metadata = event.metadata();
        if metadata.target() != "head_backup"
            || !matches!(
                *metadata.level(),
                tracing::Level::INFO | tracing::Level::WARN
            )
        {
            return;
        }
        let mut fields = Fields::new();
        fields.insert("level".into(), metadata.level().to_string());
        event.record(&mut Visit(&mut fields));
        self.0.lock().unwrap().push(fields);
    }
}

/// A live-client probe refusal, repeated so hourly checks exercise the same door.
struct ProbeRefusal {
    error: Value,
    module_frame: bool,
    calls: Arc<Mutex<usize>>,
}
impl Transport for ProbeRefusal {
    fn send(
        &self,
        body: Vec<u8>,
        _: Duration,
    ) -> std::result::Result<Vec<u8>, crate::engram_door::DoorError> {
        let request: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(request["method"], "session.checkpoint");
        assert_eq!(request["params"]["start"], 0);
        assert_eq!(request["params"]["end"], 0);
        *self.calls.lock().unwrap() += 1;
        if self.module_frame {
            Err(crate::engram_door::live_call_failure(
                &CallError::Module(FrameError {
                    code: self.error["code"].as_str().unwrap().into(),
                    message: self.error["message"].as_str().unwrap_or_default().into(),
                    detail: self.error.get("detail").cloned(),
                }),
                None,
            ))
        } else {
            Ok(serde_json::to_vec(&json!({"error": self.error})).unwrap())
        }
    }
}

#[test]
fn expected_checkpoint_probe_answers_log_info_without_warning() {
    let mut f = Fixture::new("opencode");
    f.tick(0);
    for (code, trimming) in [
        ("checkpoint_invalid_offsets", checkpoints::Trimming::On),
        ("plane_version_unsupported", checkpoints::Trimming::Off),
    ] {
        for module_frame in [false, true] {
            let backup = f.reopen();
            let calls = Arc::new(Mutex::new(0));
            let door = EngramDoor::new(LiveClient::with_transport(ProbeRefusal {
                error: json!({"code": code, "message": "refused"}),
                module_frame,
                calls: calls.clone(),
            }));
            let log = Captured::default();
            log.run(|| {
                for now in [0, 60, 3600] {
                    backup.probe_trimming(&door, std::slice::from_ref(&f.head), now);
                    assert_eq!(backup.trimming(), Some(trimming));
                }
            });
            assert_eq!(*calls.lock().unwrap(), 2);
            assert!(
                log.with_message("engram session door call failed")
                    .is_empty(),
                "expected probe answer must not warn: code={code}, module_frame={module_frame}"
            );
            let info = log.with_message("engram trimming probe answered");
            assert_eq!(info.len(), 2);
            for line in info {
                assert_eq!(line["level"], "INFO");
                assert_eq!(line["trimming"], format!("{trimming:?}"));
            }
        }
    }
}

#[test]
fn real_checkpoint_refusals_still_warn() {
    for code in ["checkpoint_invalid_offsets", "plane_version_unsupported"] {
        let h = Harness::on(
            "session.checkpoint",
            Some(Script::Call {
                error: CallError::Module(FrameError {
                    code: code.into(),
                    message: "refused".into(),
                    detail: None,
                }),
                refusal: None,
                deliver: false,
            }),
        );
        let error = h
            .log
            .run(|| h.door.checkpoint(&h.f.head.reference(), 0, 17))
            .unwrap_err();
        assert_eq!(crate::engram_door::retention_code(&error), Some(code));
        let warnings = h.log.with_message("engram session door call failed");
        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0]["level"], "WARN");
        assert_eq!(warnings[0]["method"], "session.checkpoint");
        assert_eq!(warnings[0]["cause_code"], code);
    }
}

#[test]
fn other_methods_still_warn_for_checkpoint_probe_answer_codes() {
    for code in ["checkpoint_invalid_offsets", "plane_version_unsupported"] {
        let h = Harness::on(
            "session.trim",
            Some(Script::Call {
                error: CallError::Module(FrameError {
                    code: code.into(),
                    message: "refused".into(),
                    detail: None,
                }),
                refusal: None,
                deliver: false,
            }),
        );
        h.log
            .run(|| h.door.trim(&h.f.head.reference(), 0))
            .unwrap_err();
        let warnings = h.log.with_message("engram session door call failed");
        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0]["level"], "WARN");
        assert_eq!(warnings[0]["method"], "session.trim");
        assert_eq!(warnings[0]["cause_code"], code);
    }
}

#[test]
fn unserved_checkpoint_probe_logs_info_once_and_keeps_checking() {
    let mut f = Fixture::new("opencode");
    f.tick(0);
    for (module_frame, message) in [
        (
            false,
            "service session-door does not serve method session.checkpoint",
        ),
        (true, "checkpoint support has not shipped"),
    ] {
        let backup = f.reopen();
        let calls = Arc::new(Mutex::new(0));
        let door = EngramDoor::new(LiveClient::with_transport(ProbeRefusal {
            error: json!({
                "code": "invalid_request",
                "message": message,
                "detail": {"method": "session.checkpoint", "service": "session-door"}
            }),
            module_frame,
            calls: calls.clone(),
        }));
        let log = Captured::default();
        log.run(|| {
            for now in [0, 60, 3600, 7200] {
                backup.probe_trimming(&door, std::slice::from_ref(&f.head), now);
                assert_eq!(backup.trimming(), Some(checkpoints::Trimming::Off));
            }
        });
        assert_eq!(*calls.lock().unwrap(), 3, "hourly checks must continue");
        assert!(log
            .with_message("engram session door call failed")
            .is_empty());
        assert!(log
            .with_message("engram trimming probe answered")
            .is_empty());
        let info = log.with_message("engram trimming not available");
        assert_eq!(info.len(), 1);
        assert_eq!(info[0]["level"], "INFO");

        // The once-only notice is runtime state, so a new module reports again.
        let restarted = f.reopen();
        log.run(|| restarted.probe_trimming(&door, std::slice::from_ref(&f.head), 0));
        assert_eq!(log.with_message("engram trimming not available").len(), 2);
        assert_eq!(*calls.lock().unwrap(), 4);
    }
}

#[test]
fn other_checkpoint_probe_refusals_still_warn() {
    let mut f = Fixture::new("opencode");
    f.tick(0);
    for (code, detail) in [
        (
            "invalid_request",
            json!({"method": "session.trim", "service": "session-door"}),
        ),
        (
            "invalid_request",
            json!({"method": "session.checkpoint", "service": "another-service"}),
        ),
        (
            "unavailable",
            json!({"method": "session.checkpoint", "service": "session-door"}),
        ),
        ("invalid_request", Value::Null),
    ] {
        let backup = f.reopen();
        let calls = Arc::new(Mutex::new(0));
        let door = EngramDoor::new(LiveClient::with_transport(ProbeRefusal {
            error: json!({
                "code": code,
                "message": "service session-door does not serve method session.checkpoint",
                "detail": detail
            }),
            module_frame: false,
            calls: calls.clone(),
        }));
        let log = Captured::default();
        log.run(|| {
            for now in [0, 3600] {
                backup.probe_trimming(&door, std::slice::from_ref(&f.head), now);
                assert_eq!(backup.trimming(), Some(checkpoints::Trimming::Unknown));
            }
        });
        assert_eq!(*calls.lock().unwrap(), 2);
        let warnings = log.with_message("engram session door call failed");
        assert_eq!(warnings.len(), 2, "code={code}, detail={detail}");
        assert!(warnings.iter().all(|line| line["level"] == "WARN"));
        assert!(log.with_message("engram trimming not available").is_empty());
    }
}
impl Captured {
    fn run<T>(&self, run: impl FnOnce() -> T) -> T {
        let _capture = crate::test_tracing::enter(self.clone());
        run()
    }
    fn with_message(&self, message: &str) -> Vec<Fields> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter(|fields| fields.get("message").map(String::as_str) == Some(message))
            .cloned()
            .collect()
    }
    /// The single door-failure line, checked for the request's position and
    /// for the absence of payload bytes.
    fn door_failure(&self, head: &Head) -> Fields {
        // Other calls in the pass may fail too; only the scripted admission
        // failure is checked here.
        let lines: Vec<_> = self
            .with_message("engram session door call failed")
            .into_iter()
            .filter(|line| line.get("method").map(String::as_str) == Some("session.admit"))
            .collect();
        assert_eq!(
            lines.len(),
            1,
            "expected one admission failure line: {lines:?}"
        );
        let line = lines[0].clone();
        assert_eq!(line["method"], "session.admit");
        assert_eq!(line["session_ref"], head.reference());
        assert_eq!(line["from_offset"], "0");
        assert_eq!(line["timeout_ms"], "60000");
        assert_eq!(
            line["end_offset"],
            crate::engram_door::PAYLOAD_CAP.to_string()
        );
        assert!(
            line["elapsed_ms"].parse::<u64>().unwrap() >= 5,
            "elapsed time not measured: {line:?}"
        );
        // The appended bytes are all 'p' (0x70); their hex must never be logged.
        assert!(
            line.values().all(|value| !value.contains("707070")),
            "payload hex reached the log: {line:?}"
        );
        line
    }
    fn skipped_reason(&self) -> String {
        let lines = self.with_message("head session backup skipped");
        assert_eq!(lines.len(), 1, "expected one skipped notice: {lines:?}");
        lines[0]["reason"].clone()
    }
}

#[test]
fn capture_survives_callsite_first_used_on_an_uncaptured_thread() {
    // The child has exactly one dispatcher. Other tests' dispatchers would hide
    // tracing-core's single-dispatcher interest-cache fast path.
    const CHILD: &str = "THALAMUS_CAPTURE_CALLSITE_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "head_backup::tests::door_failure_tests::capture_survives_callsite_first_used_on_an_uncaptured_thread",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "isolated capture failed:\n{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }

    fn emit() {
        tracing::warn!(target: "head_backup", "first used outside capture");
    }
    let captured = Captured::default();
    captured.run(|| {
        // Register the shared callsite without inheriting this test's observer,
        // then emit on the observed thread while its capture is still active.
        std::thread::spawn(emit).join().unwrap();
        emit();
    });
    assert_eq!(captured.with_message("first used outside capture").len(), 1);
}

#[test]
fn captures_are_thread_isolated_and_restore_after_nested_unwind() {
    let outer = Captured::default();
    let nested = Captured::default();
    let parallel = Captured::default();
    let barrier = Arc::new(std::sync::Barrier::new(2));
    std::thread::scope(|scope| {
        scope.spawn(|| {
            parallel.run(|| {
                barrier.wait();
                tracing::warn!(target: "head_backup", "parallel capture");
                barrier.wait();
            });
        });
        outer.run(|| {
            barrier.wait();
            let panic = std::panic::catch_unwind(|| {
                nested.run(|| {
                    tracing::warn!(target: "head_backup", "nested capture");
                    panic!("unwind the nested observer");
                });
            });
            assert!(panic.is_err());
            tracing::warn!(target: "head_backup", "outer capture");
            barrier.wait();
        });
    });
    tracing::warn!(target: "head_backup", "outside capture");
    for (capture, expected) in [
        (&outer, "outer capture"),
        (&nested, "nested capture"),
        (&parallel, "parallel capture"),
    ] {
        let lines = capture.0.lock().unwrap();
        assert_eq!(lines.len(), 1, "capture leaked events: {lines:?}");
        assert_eq!(lines[0]["message"], expected);
    }
}

struct Harness {
    f: Fixture,
    door: EngramDoor<LiveClient<ScriptedTransport>>,
    admits: Arc<Mutex<usize>>,
    deadlines: Arc<Mutex<Vec<(String, Duration)>>>,
    log: Captured,
}
impl Harness {
    /// A pi head with more than one payload's worth of new bytes, whose first
    /// `session.admit` fails as scripted.
    fn new(script: Script) -> Self {
        Self::on("session.admit", Some(script))
    }
    /// The same head, with the first call to the session-door method named by
    /// `scripted` failing as `script` says.
    fn on(scripted: &'static str, script: Option<Script>) -> Self {
        let f = Fixture::new("pi");
        fs::OpenOptions::new()
            .append(true)
            .open(f.pi_file())
            .unwrap()
            .write_all(&vec![b'p'; 1_200_000])
            .unwrap();
        let admits = Arc::new(Mutex::new(0));
        let deadlines = Arc::new(Mutex::new(Vec::new()));
        let clock = Arc::new(Mutex::new(std::time::Instant::now()));
        let read_clock = clock.clone();
        let door = EngramDoor::new(
            LiveClient::with_transport(ScriptedTransport {
                inner: f.fake.client(),
                scripted,
                script: Mutex::new(script),
                admits: admits.clone(),
                deadlines: deadlines.clone(),
                clock,
            })
            .with_clock(Arc::new(move || *read_clock.lock().unwrap())),
        );
        Self {
            f,
            door,
            admits,
            deadlines,
            log: Captured::default(),
        }
    }
    fn failing_tick(&self) -> String {
        let error = self
            .log
            .run(|| self.f.backup.tick(&self.door, 0))
            .expect_err("the scripted door failure was not reported");
        error.to_string()
    }
    /// A retryable failure leaves the head running, and the next pass
    /// admits every byte.
    fn assert_retried(&self) {
        assert_eq!(
            self.f.backup.paused(&self.f.head.reference()).unwrap(),
            None
        );
        self.f.backup.tick(&self.door, 60).unwrap();
        assert_eq!(
            self.f.fake.stream(&self.f.head.reference(), STREAM),
            self.f.stream_bytes(&self.f.state().stream)
        );
    }
}

fn not_sent(text: &str) -> CallError {
    CallError::NotSent(Box::new(std::io::Error::other(text.to_owned())))
}

#[test]
fn door_timeout_logs_outcome_unknown_and_keeps_inflight_recovery() {
    let h = Harness::new(Script::Call {
        error: CallError::OutcomeUnknown(Box::new(std::io::Error::other(
            "no reply within the 60s call timeout",
        ))),
        refusal: None,
        deliver: true,
    });
    let error = h.failing_tick();
    let line = h.log.door_failure(&h.f.head);
    assert_eq!(line["cause_kind"], CauseKind::OutcomeUnknown.as_str());
    assert_eq!(line["cause_code"], "door_outcome_unknown");
    assert_eq!(line["decision"], "unavailable");
    assert_eq!(
        line["error_text"],
        "request outcome unknown: no reply within the 60s call timeout"
    );
    assert!(
        error.contains("session door refused: door_outcome_unknown"),
        "{error}"
    );
    assert!(
        h.log
            .skipped_reason()
            .contains("session door refused: door_outcome_unknown"),
        "the skipped notice does not name the cause"
    );
    // The bytes landed but the reply was lost: the next pass reads Engram's
    // prefix back and compares its digest with the local prefix before
    // trusting it, then finishes the stream.
    assert_eq!(
        h.f.fake.stream(&h.f.head.reference(), STREAM).len(),
        crate::engram_door::PAYLOAD_CAP
    );
    let reads = |f: &Fixture| {
        f.fake
            .calls()
            .iter()
            .filter(|(op, _)| op == "session.read")
            .count()
    };
    let before = reads(&h.f);
    h.assert_retried();
    assert!(
        reads(&h.f) > before,
        "lost reply resumed without verifying Engram's bytes"
    );
}

#[test]
fn door_failure_notice_names_its_cause_not_backpressure() {
    let h = Harness::new(Script::Call {
        error: CallError::OutcomeUnknown(Box::new(std::io::Error::other(
            "no reply within the 60s call timeout",
        ))),
        refusal: None,
        deliver: false,
    });
    h.failing_tick();
    let skipped = h.log.with_message("head session backup skipped");
    assert!(
        skipped
            .iter()
            .all(|line| !line["reason"].contains("backpressure")),
        "a door failure was reported as backpressure: {skipped:?}"
    );
    let reason = h.log.skipped_reason();
    assert!(reason.starts_with("head_backup_admission"), "{reason}");
    assert!(
        reason.contains("session door refused: door_outcome_unknown"),
        "{reason}"
    );
    let notices = &h.f.backup.runtime.lock().unwrap().notices;
    let head = h.f.head.reference();
    assert!(!notices.contains(&format!("{head}:head_backup_backpressure")));
    assert!(notices.contains(&format!("{head}:head_backup_admission")));
}

#[test]
fn door_route_open_refusal_logs_the_daemon_code_and_retries() {
    let h = Harness::new(Script::Call {
        error: not_sent("route.open failed for target engram/session-door: module_warming"),
        refusal: Some(FrameError {
            code: "module_warming".into(),
            message: "engram is still starting".into(),
            detail: Some(json!({ "reason": "required_capability_unprovided" })),
        }),
        deliver: false,
    });
    let error = h.failing_tick();
    let line = h.log.door_failure(&h.f.head);
    assert_eq!(line["cause_kind"], CauseKind::NotSent.as_str());
    assert_eq!(line["cause_code"], "module_warming");
    assert_eq!(line["route_open_code"], "module_warming");
    assert_eq!(line["error_message"], "engram is still starting");
    assert_eq!(
        line["error_detail"],
        r#"{"reason":"required_capability_unprovided"}"#
    );
    assert_eq!(line["decision"], "unavailable");
    assert!(
        error.contains("session door refused: module_warming"),
        "{error}"
    );
    assert!(h.f.fake.stream(&h.f.head.reference(), STREAM).is_empty());
    h.assert_retried();
}

#[test]
fn door_module_error_frame_logs_code_message_and_detail_and_retries() {
    let h = Harness::new(Script::Call {
        error: CallError::Module(FrameError {
            code: "storage_unavailable".into(),
            message: "spool volume is read-only".into(),
            detail: Some(json!({ "volume": "spool" })),
        }),
        refusal: None,
        deliver: false,
    });
    let error = h.failing_tick();
    let line = h.log.door_failure(&h.f.head);
    assert_eq!(line["cause_kind"], CauseKind::ModuleError.as_str());
    assert_eq!(line["cause_code"], "storage_unavailable");
    assert_eq!(line["error_message"], "spool volume is read-only");
    assert_eq!(line["error_detail"], r#"{"volume":"spool"}"#);
    // A module code still decides, as before.
    assert_eq!(line["decision"], "storage_unavailable");
    assert!(
        error.contains("session door refused: storage_unavailable"),
        "{error}"
    );
    h.assert_retried();
}

#[test]
fn door_reply_error_member_keeps_engram_code_and_retries() {
    let h = Harness::new(Script::Reply(
        br#"{"error":{"code":"quota_exceeded","message":"daily upload quota reached","detail":{"limitBytes":1024}}}"#,
    ));
    let error = h.failing_tick();
    let line = h.log.door_failure(&h.f.head);
    assert_eq!(line["cause_kind"], CauseKind::ReplyError.as_str());
    assert_eq!(line["cause_code"], "quota_exceeded");
    assert_eq!(line["error_message"], "daily upload quota reached");
    assert_eq!(line["error_detail"], r#"{"limitBytes":1024}"#);
    assert_eq!(line["decision"], "unavailable");
    assert!(
        error.contains("session door refused: quota_exceeded"),
        "{error}"
    );
    h.assert_retried();
}

#[test]
fn door_unparseable_reply_logs_door_reply_unparseable_and_retries() {
    let h = Harness::new(Script::Reply(b"pppp not json"));
    let error = h.failing_tick();
    let line = h.log.door_failure(&h.f.head);
    assert_eq!(line["cause_kind"], CauseKind::ReplyUnparseable.as_str());
    assert_eq!(line["cause_code"], "door_reply_unparseable");
    assert_eq!(line["decision"], "unavailable");
    assert!(
        !line["error_text"].contains("pppp"),
        "reply bytes reached the log: {line:?}"
    );
    assert!(
        error.contains("session door refused: door_reply_unparseable"),
        "{error}"
    );
    h.assert_retried();
}

#[test]
fn door_reply_without_result_or_error_logs_door_reply_unrecognized() {
    let h = Harness::new(Script::Reply(br#"{"accepted":true}"#));
    let error = h.failing_tick();
    let line = h.log.door_failure(&h.f.head);
    assert_eq!(line["cause_kind"], CauseKind::ReplyUnrecognized.as_str());
    assert_eq!(line["cause_code"], "door_reply_unrecognized");
    assert!(
        error.contains("session door refused: door_reply_unrecognized"),
        "{error}"
    );
    h.assert_retried();
}

#[test]
fn door_stop_code_still_pauses_the_head_and_logs_its_cause() {
    let h = Harness::new(Script::Call {
        error: CallError::Module(FrameError {
            code: "taken_over".into(),
            message: "another machine holds this session".into(),
            detail: None,
        }),
        refusal: None,
        deliver: false,
    });
    let error = h.failing_tick();
    let line = h.log.door_failure(&h.f.head);
    assert_eq!(line["cause_kind"], CauseKind::ModuleError.as_str());
    assert_eq!(line["cause_code"], "taken_over");
    assert_eq!(line["decision"], "taken_over");
    assert_eq!(line["error_message"], "another machine holds this session");
    assert!(error.contains("head_backup_taken_over"), "{error}");
    assert_eq!(
        h.f.backup.paused(&h.f.head.reference()).unwrap().as_deref(),
        Some("head_backup_taken_over")
    );
    let state = h.f.state();
    h.f.backup.tick(&h.door, 60).unwrap();
    assert_eq!(
        *h.admits.lock().unwrap(),
        1,
        "a stopped head retried admission"
    );
    assert_eq!(h.f.state().stream, state.stream);
}

impl Harness {
    /// Prepare and export a move of the head through the scripted door.
    fn move_head(&mut self) -> std::result::Result<(), ErrorBody> {
        for op in ["agent_data.prepare", "agent_data.export"] {
            let step = request(op, &self.f.head);
            self.f
                .backup
                .dispatch(&mut self.f.ledger, &step, &self.door, |l, d| {
                    l.agent_data(&step, &Idle, d)
                })?;
        }
        Ok(())
    }
    fn called(&self, method: &str) -> bool {
        self.deadlines
            .lock()
            .unwrap()
            .iter()
            .any(|(called, _)| called == method)
    }
}

#[test]
fn background_reads_offsets_without_cover_and_a_move_covers_with_ten_minutes() {
    let mut h = Harness::on("none", None);
    h.f.backup.tick(&h.door, 0).unwrap();
    assert_eq!(
        h.f.fake.stream(&h.f.head.reference(), STREAM),
        h.f.stream_bytes(&h.f.state().stream)
    );
    for method in ["session.offsets", "session.admit"] {
        assert!(h.called(method), "the pass never called {method}");
    }
    assert!(
        !h.called("session.cover"),
        "a background pass waited on Engram's upload"
    );
    // A move must still confirm cloud coverage before it completes.
    h.move_head().unwrap();
    assert!(h.called("session.cover"), "the move never called cover");
    for (method, deadline) in h.deadlines.lock().unwrap().iter() {
        let expected = if method == "session.cover" {
            Duration::from_secs(600)
        } else {
            Duration::from_secs(60)
        };
        assert_eq!(*deadline, expected, "{method} used the wrong deadline");
    }
}

#[test]
fn move_cover_timeout_is_logged_with_its_method_deadline_and_elapsed_time() {
    let mut h = Harness::on(
        "session.cover",
        Some(Script::Call {
            error: CallError::OutcomeUnknown(Box::new(std::io::Error::other(
                "no reply within the call timeout",
            ))),
            refusal: None,
            deliver: false,
        }),
    );
    // Background passes never call cover, so the scripted failure waits for
    // the move.
    h.f.backup.tick(&h.door, 0).unwrap();
    let log = h.log.clone();
    log.run(|| h.move_head())
        .expect_err("the move completed although cover timed out");
    let lines: Vec<_> = h
        .log
        .with_message("engram session door call failed")
        .into_iter()
        .filter(|line| line.get("method").map(String::as_str) == Some("session.cover"))
        .collect();
    assert_eq!(lines.len(), 1, "expected one cover failure line: {lines:?}");
    let line = &lines[0];
    assert_eq!(line["session_ref"], h.f.head.reference());
    assert_eq!(line["timeout_ms"], "600000");
    assert_eq!(line["cause_kind"], CauseKind::OutcomeUnknown.as_str());
    assert_eq!(line["cause_code"], "door_outcome_unknown");
    assert!(
        line["elapsed_ms"].parse::<u64>().unwrap() >= 5,
        "elapsed time not measured: {line:?}"
    );
    h.move_head().unwrap();
}

#[test]
fn offsets_failure_is_logged_by_name_and_retried_without_falling_back_to_cover() {
    // An Engram too old to know `session.offsets` refuses the method. The
    // pass names that failure and the head retries on its next pass; it
    // never asks `session.cover` for the position instead.
    let h = Harness::on(
        "session.offsets",
        Some(Script::Call {
            error: CallError::Module(FrameError {
                code: "method_not_found".into(),
                message: "unknown session-door method".into(),
                detail: None,
            }),
            refusal: None,
            deliver: false,
        }),
    );
    let error = h.failing_tick();
    let lines: Vec<_> = h
        .log
        .with_message("engram session door call failed")
        .into_iter()
        .filter(|line| line.get("method").map(String::as_str) == Some("session.offsets"))
        .collect();
    assert_eq!(
        lines.len(),
        1,
        "expected one offsets failure line: {lines:?}"
    );
    assert_eq!(lines[0]["session_ref"], h.f.head.reference());
    assert_eq!(lines[0]["timeout_ms"], "60000");
    assert_eq!(lines[0]["cause_code"], "method_not_found");
    assert!(
        error.contains("session door refused: method_not_found"),
        "{error}"
    );
    assert!(
        h.log.skipped_reason().contains("method_not_found"),
        "the skipped notice does not name the failure"
    );
    assert!(!h.called("session.cover"), "fell back to session.cover");
    h.assert_retried();
    assert!(!h.called("session.cover"), "fell back to session.cover");
}

#[test]
fn retryable_lease_refusal_backs_off_persists_and_resets_on_success() {
    let h = Harness::new(Script::Reply(br#"{"error":{"code":"lease_acquiring","message":"writer_fold_failed: storage_ceiling_exceeded"}}"#));
    h.failing_tick();
    assert!(h.f.backup.paused(&h.f.head.reference()).unwrap().is_none());
    let status = h.f.backup.retry_status().unwrap();
    assert_eq!(status[0]["code"], "lease_acquiring");
    assert_eq!(status[0]["next_attempt_at"], 60);
    assert!(status[0]["cause"]
        .as_str()
        .unwrap()
        .contains("storage_ceiling_exceeded"));
    let reopened = h.f.reopen();
    assert_eq!(reopened.retry_status().unwrap(), status);
    reopened.set_source(Arc::new(Heads(vec![h.f.head.clone()])));
    for attempt in 1..=7 {
        let now = reopened.retry_status().unwrap()[0]["next_attempt_at"]
            .as_u64()
            .unwrap();
        reopened
            .retry_later(
                &h.f.head.reference(),
                "session door refused: lease_acquiring; code=lease_acquiring; cause=full cloud",
                now,
            )
            .unwrap();
        let next = reopened.retry_status().unwrap()[0]["next_attempt_at"]
            .as_u64()
            .unwrap();
        assert_eq!(next - now, (60 * (1u64 << attempt)).min(1800));
    }
    let next = reopened.retry_status().unwrap()[0]["next_attempt_at"]
        .as_u64()
        .unwrap();
    reopened.tick(&h.door, next - CHECK_SECONDS).unwrap();
    assert_eq!(
        *h.admits.lock().unwrap(),
        1,
        "retried before backoff expired"
    );
    // Reopen each boundary probe so the CHECK_SECONDS last_check throttle cannot skip it.
    let reopened = h.f.reopen();
    reopened.set_source(Arc::new(Heads(vec![h.f.head.clone()])));
    reopened.tick(&h.door, next - 1).unwrap();
    assert_eq!(
        *h.admits.lock().unwrap(),
        1,
        "retried one second before backoff expired"
    );
    let reopened = h.f.reopen();
    reopened.set_source(Arc::new(Heads(vec![h.f.head.clone()])));
    reopened.tick(&h.door, next).unwrap();
    assert_eq!(reopened.retry_status().unwrap(), json!([]));
}

#[test]
fn old_lumped_lease_pause_rechecks_offsets_and_resumes_next_real_batch() {
    let mut f = Fixture::new("pi");
    f.head.native_id = "7a230cbc".into();
    let path = f.pi_file();
    let mut header: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    header["id"] = f.head.native_id.clone().into();
    let named = path.with_file_name("timestamp_7a230cbc.jsonl");
    fs::remove_file(path).unwrap();
    fs::write(&named, format!("{header}\n")).unwrap();
    f.backup.set_source(Arc::new(Heads(vec![f.head.clone()])));
    f.tick(0);
    f.tick(BACKSTOP_SECONDS);
    let state = f.state();
    f.fake.hold_cloud(Some(0));
    super::identity_tests::before_pause_detail_migration(&f);
    f.backup
        .store
        .with_conn(|c| {
            c.execute(
                "INSERT OR REPLACE INTO hb_pause VALUES (?1,'head_backup_lease_refused')",
                [f.head.reference()],
            )?;
            Ok(())
        })
        .unwrap();
    let backup = f.reopen();
    backup.set_source(Arc::new(Heads(vec![f.head.clone()])));
    let admits = f.fake.method_count("session.admit");
    let offsets = f.fake.method_count("session.offsets");
    backup.tick(&f.door(), 0).unwrap();
    assert!(backup.paused(&f.head.reference()).unwrap().is_none());
    assert!(f.fake.method_count("session.offsets") > offsets);
    assert_eq!(f.fake.method_count("session.admit"), admits);
    assert_eq!(
        f.fake.stream(&f.head.reference(), STREAM),
        f.stream_bytes(&state.stream)
    );
    f.fake.hold_cloud(None);
    fs::OpenOptions::new()
        .append(true)
        .open(named)
        .unwrap()
        .write_all(b"new native bytes\n")
        .unwrap();
    backup.tick(&f.door(), CHECK_SECONDS).unwrap();
    assert_eq!(f.fake.method_count("session.admit"), admits);
    backup
        .tick(&f.door(), CHECK_SECONDS + BACKSTOP_SECONDS)
        .unwrap();
    assert_eq!(f.fake.method_count("session.admit"), admits + 1);
    let calls = f.fake.calls();
    let (_, params) = calls
        .iter()
        .rev()
        .find(|(method, _)| method == "session.admit")
        .unwrap();
    assert_eq!(params["fromOffset"], state.stream.length);
    assert!(!params["bytes"].as_str().unwrap().is_empty());
}

#[test]
fn old_lumped_lease_pause_cannot_lift_when_durable_end_diverged() {
    let mut f = Fixture::new("pi");
    f.pi_file();
    f.tick(0);
    f.tick(BACKSTOP_SECONDS);
    f.backup
        .store
        .with_conn(|c| {
            c.execute(
                "INSERT OR REPLACE INTO hb_pause VALUES (?1,'head_backup_lease_refused')",
                [f.head.reference()],
            )?;
            Ok(())
        })
        .unwrap();
    f.fake.reset_stream(&f.head.reference());
    let backup = f.reopen();
    backup.set_source(Arc::new(Heads(vec![f.head.clone()])));
    assert!(backup
        .tick(&f.door(), 0)
        .unwrap_err()
        .to_string()
        .contains("head_backup_stream_diverged"));
    assert_eq!(
        backup.paused(&f.head.reference()).unwrap().as_deref(),
        Some("head_backup_stream_diverged")
    );
}

#[test]
fn reply_ownership_codes_pause_with_complete_details() {
    for reply in [
        br#"{"error":{"code":"lease_held_elsewhere","message":"other writer","detail":{"state":"held"}}}"#.as_slice(),
        br#"{"error":{"code":"container_handed_off","message":"move owns container"}}"#,
        br#"{"error":{"code":"cut_pending_handoff","message":"move owns cut"}}"#,
        br#"{"error":{"code":"takeover_verification_failed","message":"not verified"}}"#,
        br#"{"error":{"code":"lease_not_writable","message":"not writable","detail":{"state":"forked"}}}"#,
    ] {
        let h = Harness::new(Script::Reply(reply));
        h.failing_tick();
        assert_eq!(h.f.backup.paused(&h.f.head.reference()).unwrap().as_deref(), Some("head_backup_lease_refused"));
        let pauses = h.f.backup.pause_status().unwrap();
        let expected: Value = serde_json::from_slice(reply).unwrap();
        assert!(pauses[0]["cause"].as_str().unwrap().contains(expected["error"]["code"].as_str().unwrap()));
        assert!(pauses[0]["cause"].as_str().unwrap().contains(expected["error"]["message"].as_str().unwrap()));
        h.f.backup.tick(&h.door, 60).unwrap();
        assert_eq!(*h.admits.lock().unwrap(), 1);
    }
}

#[test]
fn retry_cause_quoting_stop_codes_does_not_pause() {
    let h = Harness::new(Script::Reply(br#"{"error":{"code":"lease_unavailable","message":"previous head_backup_lease_refused: head_backup_stream_diverged: pi_session_rewritten","detail":{"oldCode":"head_backup_taken_over"}}}"#));
    h.failing_tick();
    assert!(h.f.backup.paused(&h.f.head.reference()).unwrap().is_none());
    assert_eq!(
        h.f.backup.retry_status().unwrap()[0]["code"],
        "lease_unavailable"
    );
    h.assert_retried();
}
