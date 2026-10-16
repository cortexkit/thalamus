use super::fake::{FakeMc, Reply};
use super::*;
use serde::de::DeserializeOwned;
use serde_json::json;

fn request(operation: Operation) -> Request {
    Request {
        schema_version: Version::V1,
        request_id: "request-1".into(),
        command_id: Some("command-1".into()),
        target: Target {
            session: "session-1".into(),
            scope_epoch: 1,
            project_generation: 1,
            lineage_generation: 1,
        },
        deadline_ms: 5000,
        operation,
        params: json!({}),
    }
}

#[test]
fn shared_command_grammar_cases() {
    let cases: Vec<Value> = serde_json::from_str(include_str!(
        "../../../../opencode-plugin/thalamus/mc-ui/grammar-cases.json"
    ))
    .unwrap();
    assert!(cases.len() >= 70);
    for case in cases {
        let hosts = match case["host"].as_str().unwrap() {
            "both" => vec![grammar::Host::Opencode, grammar::Host::Pi],
            "opencode" => vec![grammar::Host::Opencode],
            "pi" => vec![grammar::Host::Pi],
            other => panic!("unknown fixture host {other}"),
        };
        for host in hosts {
            let result = match grammar::parse(
                host,
                case["command"].as_str().unwrap(),
                case["args"].as_str().unwrap(),
            ) {
                Ok(command) => json!({"ok":command}),
                Err(refusal) => serde_json::to_value(refusal).unwrap(),
            };
            assert_eq!(result, case["expected"], "{}: {host:?}", case["name"]);
        }
    }
}

fn round_trip_bytes<T: DeserializeOwned + Serialize>(raw: &str) {
    let parsed: T = serde_json::from_str(raw).unwrap();
    assert_eq!(serde_json::to_string(&parsed).unwrap(), raw);
}

#[test]
fn documented_wire_examples_round_trip_bytes() {
    let doc = include_str!("../../../../docs/harness-mc-ui-protocol.md");
    let mut heading = "";
    let mut examples = 0;
    let mut lines = doc.lines();
    while let Some(line) = lines.next() {
        if let Some(title) = line.strip_prefix("### ") {
            heading = title.split(':').next().unwrap();
        }
        if line != "```json" {
            continue;
        }
        let raw = lines.next().unwrap();
        assert_eq!(lines.next(), Some("```"), "one pinned wire value per block");
        match heading {
            "Capabilities" => round_trip_bytes::<Capabilities>(raw),
            "ReadModel" => round_trip_bytes::<ReadModel>(raw),
            "UiError" => round_trip_bytes::<UiError>(raw),
            "Admission" => round_trip_bytes::<Admission>(raw),
            "JobState" => round_trip_bytes::<JobState>(raw),
            "Event" => round_trip_bytes::<Event>(raw),
            "ConfirmationToken" => round_trip_bytes::<ConfirmationToken>(raw),
            _ => panic!("untyped JSON example: {heading}"),
        }
        examples += 1;
    }
    assert_eq!(examples, 14, "no example silently disappears");
}

#[test]
fn relay_error_preserves_origin() {
    let error = UiError::relay(RelayCode::NotAdmitted, "Session not admitted");
    assert_eq!(
        serde_json::to_value(&error).unwrap(),
        json!({"source":"relay","code":"not_admitted","retryable":false,"message":"Session not admitted"})
    );
    assert_eq!(
        serde_json::from_value::<UiError>(serde_json::to_value(error).unwrap())
            .unwrap()
            .origin,
        ErrorOrigin::Relay {
            code: RelayCode::NotAdmitted
        }
    );
}

#[test]
fn error_vocabulary_and_versions_are_fenced() {
    let raw = json!({"source":"module","code":"MC/Future/Case-Sensitive:code","retryable":true,"job_id":"job-1","message":"sanitized"});
    let error: UiError = serde_json::from_value(raw.clone()).unwrap();
    assert_eq!(serde_json::to_value(error).unwrap(), raw);
    assert!(serde_json::from_value::<UiError>(
        json!({"source":"relay","code":"future_code","retryable":false,"message":"no"})
    )
    .is_err());
    assert!(serde_json::from_str::<Version>("\"2\"").is_err());
    assert!(serde_json::from_str::<Version>("1").is_err());
    let mut names = std::collections::BTreeSet::new();
    assert_eq!(OPERATIONS.len(), 18);
    for (op, name) in OPERATIONS {
        assert!(names.insert(name));
        assert_eq!(
            serde_json::from_value::<Operation>(json!(name)).unwrap(),
            *op
        );
        assert_eq!(serde_json::to_value(op).unwrap(), json!(name));
    }
    assert!(serde_json::from_str::<Operation>("\"unnegotiated\"").is_err());
}

#[test]
fn full_inventory_has_explicit_mapping() {
    use inventory::*;
    assert_eq!(SHARED_COMMANDS.len(), 7);
    assert_eq!(PI_COMMANDS, &["todos"]);
    assert_eq!(OPENCODE_RPCS.len(), 15);
    assert_eq!(UNREGISTERED_CLIENT_CALLS, &["dream"]);
    for name in SHARED_COMMANDS {
        for pi in [false, true] {
            assert!(
                command_mapping(name, pi).is_some(),
                "unmapped command {name}"
            );
        }
    }
    assert!(command_mapping("todos", true).is_some());
    assert!(command_mapping("todos", false).is_none());
    let mut unique = std::collections::BTreeSet::new();
    for name in OPENCODE_RPCS.iter().chain(UNREGISTERED_CLIENT_CALLS) {
        assert!(unique.insert(name), "duplicate inventory entry {name}");
        assert!(rpc_mapping(name).is_some(), "unmapped RPC {name}");
    }
    for name in ["debug.memoryUsage", "debug.heapSnapshot", "dream"] {
        assert!(
            matches!(rpc_mapping(name), Some(Mapping::Unsupported(reason)) if !reason.is_empty())
        );
    }
    let Reply::Capabilities(caps) = FakeMc::default().request(&request(Operation::UiCapabilities))
    else {
        panic!()
    };
    assert_eq!(caps.ui_capabilities.len(), 24);
    for name in SHARED_COMMANDS.iter().chain(PI_COMMANDS) {
        assert!(caps
            .ui_capabilities
            .contains_key(&format!("command/{name}")));
    }
    for name in OPENCODE_RPCS.iter().chain(UNREGISTERED_CLIENT_CALLS) {
        assert!(caps
            .ui_capabilities
            .contains_key(&format!("opencode.rpc/{name}")));
    }
}

#[test]
fn fake_reads_preserve_each_state_and_sentinels() {
    let mc = FakeMc::default();
    for operation in [
        Operation::ReadSidebar,
        Operation::ReadStatus,
        Operation::ReadEmbed,
        Operation::ReadCompartmentCount,
        Operation::ReadTodos,
    ] {
        for state in ["available", "disabled", "paused", "unknown", "error"] {
            let mut req = request(operation);
            req.params = json!({"variant":state});
            let Reply::Read(read) = mc.request(&req) else {
                panic!()
            };
            let wire = serde_json::to_value(read).unwrap();
            assert_eq!(wire["read"]["state"], state);
            assert_eq!(wire["read"]["provenance"]["authority"], "mc");
            assert_eq!(wire["read"]["generation"], 1);
            assert_eq!(wire["read"]["as_of_ms"], 1000);
            if state != "available" {
                assert!(wire["read"].get("value").is_none());
            }
        }
    }
    let Reply::Read(ReadModel::Status(status)) = mc.request(&request(Operation::ReadStatus)) else {
        panic!()
    };
    let ReadState::Available { value } = status.state else {
        panic!()
    };
    assert_eq!(value["cacheTtlMs"], -1);
    assert_eq!(value["cacheRemainingMs"], 0);
    assert_eq!(value["schema_version"], Value::Null);
    let mut zero = value.clone();
    zero.insert("schema_version".into(), json!(0));
    assert_ne!(zero, value);
    let Reply::Read(ReadModel::CompartmentCount(count)) =
        mc.request(&request(Operation::ReadCompartmentCount))
    else {
        panic!()
    };
    assert_eq!(
        count.state,
        ReadState::Available {
            value: CompartmentCount { count: 0 }
        }
    );
    let Reply::Read(ReadModel::Todos(todos)) = mc.request(&request(Operation::ReadTodos)) else {
        panic!()
    };
    assert_eq!(
        todos.state,
        ReadState::Available {
            value: TodoSnapshot { items: vec![] }
        }
    );
}

#[test]
fn fake_runner_refusals_are_by_name_and_flush_arms_refresh() {
    let mc = FakeMc::default();
    for (op, name) in [
        (Operation::Dream, "dream"),
        (Operation::RecompPreview, "recomp"),
        (Operation::RecompStart, "recomp"),
        (Operation::Wrapup, "wrapup"),
    ] {
        let Reply::Admission(Admission::Refusal { error }) = mc.request(&request(op)) else {
            panic!()
        };
        assert_eq!(
            error.origin,
            ErrorOrigin::Module {
                code: format!("{name}_unsupported")
            }
        );
        assert!(error.message.starts_with(&format!("{name}:")));
    }
    let mut req = request(Operation::Flush);
    let Reply::Admission(Admission::Completed { value }) = mc.request(&req) else {
        panic!()
    };
    assert_eq!(
        value,
        json!({"pending":{"count":3,"tag_ids":["tag-1","tag-2","tag-3"]},"job_id":"job-1","obligations":["materialize","history_refresh","system_refresh"]})
    );
    assert_eq!(
        mc.request(&req),
        Reply::Admission(Admission::Completed {
            value: value.clone()
        })
    );
    let mut lookup = request(Operation::JobRead);
    lookup.params = json!({"job_id":value["job_id"]});
    for _ in 0..2 {
        assert!(matches!(
            mc.request(&lookup),
            Reply::Job(Some(Job {
                state: JobState::Armed,
                ..
            }))
        ));
    }
    let mut handoff = request(Operation::FlushHandoff);
    handoff.params = json!({"job_id":value["job_id"],"obligations":[]});
    assert!(matches!(
        mc.request(&handoff),
        Reply::Admission(Admission::Refusal { .. })
    ));
    handoff.params["obligations"] = value["obligations"].clone();
    assert!(matches!(
        mc.request(&handoff),
        Reply::Admission(Admission::Completed { .. })
    ));
    assert!(matches!(
        mc.request(&lookup),
        Reply::Job(Some(Job {
            state: JobState::Armed,
            ..
        }))
    ));
    assert!(matches!(
        mc.request(&lookup),
        Reply::Job(Some(Job {
            state: JobState::Drained { count: 3 },
            ..
        }))
    ));
    req.params = json!({"compaction_off":true});
    assert!(matches!(
        mc.request(&req),
        Reply::Admission(Admission::NoOp { .. })
    ));
}

#[test]
fn fake_new_flush_supersedes_armed_job_without_duplicate_readmitting() {
    let mc = FakeMc::default();
    let mut first = request(Operation::Flush);
    let original = mc.request(&first);
    first.command_id = Some("command-2".into());
    mc.request(&first);
    first.command_id = Some("command-1".into());
    assert_eq!(mc.request(&first), original);
    let mut lookup = request(Operation::JobRead);
    lookup.params = json!({"command_id":"command-1"});
    assert!(matches!(
        mc.request(&lookup),
        Reply::Job(Some(Job {
            state: JobState::Superseded,
            ..
        }))
    ));
    lookup.params = json!({"command_id":"command-2"});
    assert!(matches!(
        mc.request(&lookup),
        Reply::Job(Some(Job {
            state: JobState::Armed,
            ..
        }))
    ));
}

#[test]
fn fake_duplicate_command_returns_same_job() {
    let mc = std::sync::Arc::new(FakeMc::default());
    let req = request(Operation::Embed);
    let first = mc.request(&req);
    assert_eq!(mc.request(&req), first);
    let threads: Vec<_> = (0..8)
        .map(|_| {
            let (mc, req) = (mc.clone(), req.clone());
            std::thread::spawn(move || mc.request(&req))
        })
        .collect();
    for thread in threads {
        assert_eq!(thread.join().unwrap(), first);
    }
    let mut lookup = request(Operation::JobRead);
    lookup.params = json!({"command_id":"command-1"});
    let Reply::Job(Some(job)) = mc.request(&lookup) else {
        panic!()
    };
    assert_eq!(
        first,
        Reply::Admission(Admission::Accepted {
            command_id: job.command_id,
            job_id: job.job_id
        })
    );
}

#[test]
fn fake_command_mismatch_and_session_keys_are_distinct() {
    let mc = FakeMc::default();
    let mut req = request(Operation::Embed);
    let first = mc.request(&req);
    req.params = json!({"action":"pause"});
    assert!(
        matches!(mc.request(&req), Reply::Admission(Admission::Refusal { error: UiError { origin: ErrorOrigin::Module { code }, .. } }) if code == "command_parameter_mismatch")
    );
    req.params = json!({});
    req.operation = Operation::Rescore;
    assert!(matches!(
        mc.request(&req),
        Reply::Admission(Admission::Refusal { .. })
    ));
    req.operation = Operation::Embed;
    req.target.session = "session-2".into();
    assert_ne!(mc.request(&req), first);
}

#[test]
fn fake_job_lookup_cancel_and_too_late() {
    let mc = FakeMc::default();
    let Reply::Admission(Admission::Accepted { job_id, .. }) =
        mc.request(&request(Operation::Embed))
    else {
        panic!()
    };
    let mut req = request(Operation::JobRead);
    req.params = json!({"job_id":job_id});
    assert!(matches!(
        mc.request(&req),
        Reply::Job(Some(Job {
            state: JobState::Queued,
            ..
        }))
    ));
    req.operation = Operation::JobCancel;
    assert_eq!(mc.request(&req), Reply::Cancel(CancelResult::Pending));
    req.operation = Operation::JobRead;
    assert!(matches!(
        mc.request(&req),
        Reply::Job(Some(Job {
            state: JobState::CancelRequested,
            ..
        }))
    ));
    mc.complete("session-1", "command-1");
    req.operation = Operation::JobCancel;
    assert_eq!(mc.request(&req), Reply::Cancel(CancelResult::TooLate));
    req.target.session = "session-2".into();
    assert_eq!(mc.request(&req), Reply::Cancel(CancelResult::NotFound));
    req.operation = Operation::JobRead;
    assert_eq!(mc.request(&req), Reply::Job(None));
}

#[test]
fn fake_events_resume_with_gaps_and_sender_currentness() {
    let mc = FakeMc::default();
    let mut req = request(Operation::UiEvents);
    let Reply::Events(batch) = mc.request(&req) else {
        panic!()
    };
    assert_eq!(
        batch.events.iter().map(|e| e.sequence).collect::<Vec<_>>(),
        [1, 3, 4]
    );
    assert!(batch.gap);
    req.params = json!({"after_sequence":1});
    let Reply::Events(batch) = mc.request(&req) else {
        panic!()
    };
    assert!(batch.gap);
    assert_eq!(batch.events[0].sequence, 3);
    req.params = json!({"after_sequence":3});
    let Reply::Events(batch) = mc.request(&req) else {
        panic!()
    };
    assert!(!batch.gap);
    assert_eq!(batch.events.len(), 1);
    req.target.scope_epoch = 2;
    let Reply::Events(batch) = mc.request(&req) else {
        panic!()
    };
    assert!(batch.events.is_empty());
    req.operation = Operation::NoticeCurrentness;
    for (id, expected) in [
        ("notice-1", NoticeCurrentness::Current),
        ("withdrawn", NoticeCurrentness::Withdrawn),
        ("superseded", NoticeCurrentness::Superseded),
        ("missing", NoticeCurrentness::Unknown),
    ] {
        req.params = json!({"notice_id":id});
        assert_eq!(mc.request(&req), Reply::Currentness(expected));
    }
}
