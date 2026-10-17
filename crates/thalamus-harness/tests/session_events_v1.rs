//! Pinned vectors for the harness session events contract, `v1`
//! (`docs/harness-session-events.md`). The expected payload bytes in the vector file were
//! written independently of this crate's serializer, so a change in field order, naming,
//! optional-field handling or `session_ref` derivation shows up as a byte mismatch.
use serde::Deserialize;
use std::collections::BTreeSet;
use thalamus_harness::session_events::{
    from_adapter_event, subject, Detail, ErrorClass, EventKind, ExitReason, Observation, Scope,
    SessionBinding, SessionEvent, SessionRef,
};
use thalamus_harness::{
    AdapterEvent, AdapterEventKind, DeliveryId, FactSource, HarnessIdentity, MessageId,
    ProviderUsage, Quality, SessionId, TurnId, TurnOutcome,
};

const VECTORS: &str = include_str!("vectors/session-events-v1.json");

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct File {
    #[allow(dead_code)]
    contract: String,
    planted: Planted,
    vectors: Vec<Vector>,
    refused: Vec<Refused>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Planted {
    secret: String,
    text: String,
    path: String,
    project_root: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Vector {
    name: String,
    acct: String,
    kind: Option<EventKind>,
    bind: Bind,
    session_ref: String,
    adapter_event: AdapterEvent,
    observation: ObservationInput,
    subject: Option<String>,
    payload: Option<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Bind {
    harness: HarnessIdentity,
    project_root: String,
    session: String,
    scope: Option<Scope>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ObservationInput {
    at_ms: u64,
    #[serde(default)]
    ended_at_ms: Option<u64>,
    #[serde(default)]
    reconciled_outcome: Option<TurnOutcome>,
    #[serde(default)]
    error_class: Option<ErrorClass>,
    #[serde(default)]
    detail: Option<Detail>,
    #[serde(default)]
    exit_reason: Option<ExitReason>,
}
impl From<&ObservationInput> for Observation {
    fn from(o: &ObservationInput) -> Self {
        Observation {
            at_ms: o.at_ms,
            ended_at_ms: o.ended_at_ms,
            reconciled_outcome: o.reconciled_outcome,
            error_class: o.error_class,
            detail: o.detail.clone(),
            exit_reason: o.exit_reason,
        }
    }
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Refused {
    name: String,
    kind: EventKind,
    payload: String,
}

fn load() -> File {
    serde_json::from_str(VECTORS).expect("vector file matches its schema")
}

fn binding(bind: &Bind) -> SessionBinding {
    SessionBinding::new(
        bind.harness,
        &bind.project_root,
        &bind.session,
        bind.scope.clone(),
    )
}

/// Runs a vector's adapter event through the mapper.
fn produce(v: &Vector) -> Option<SessionEvent> {
    from_adapter_event(
        &binding(&v.bind),
        &v.adapter_event,
        &(&v.observation).into(),
    )
}

#[test]
fn vectors_cover_every_kind_and_the_edge_cases() {
    let file = load();
    let published: Vec<&Vector> = file
        .vectors
        .iter()
        .filter(|v| v.payload.is_some())
        .collect();
    let kinds: BTreeSet<&str> = published
        .iter()
        .map(|v| v.kind.expect("a published vector names its kind").as_str())
        .collect();
    for kind in EventKind::ALL {
        assert!(kinds.contains(kind.as_str()), "no vector for {kind:?}");
    }
    let has = |needle: &str| {
        published
            .iter()
            .any(|v| v.payload.as_ref().unwrap().contains(needle))
    };
    assert!(has("\"scope\":null"), "no vector with scope: null");
    assert!(
        has("\"outcome\":\"failed\"") && has("\"error_class\":\"provider_quota\""),
        "no failed turn with an error class"
    );
    assert!(
        has("\"reason\":\"attach_failed\",\"error_class\""),
        "no host exit carrying an error"
    );
    assert!(
        file.vectors
            .iter()
            .any(|v| v.kind == Some(EventKind::TurnEnded) && v.payload.is_none()),
        "no vector for a weak turn end that is not published"
    );
}

#[test]
fn vectors_map_to_exact_bytes_and_subjects() {
    for v in load().vectors {
        let binding = binding(&v.bind);
        assert_eq!(
            binding.session_ref.as_str(),
            v.session_ref,
            "{}: session_ref",
            v.name
        );
        let produced = produce(&v);
        match (&produced, &v.payload) {
            (None, None) => {}
            (Some(event), Some(payload)) => {
                assert_eq!(
                    String::from_utf8(event.to_bytes()).unwrap(),
                    *payload,
                    "{}: payload bytes",
                    v.name
                );
                assert_eq!(Some(event.kind()), v.kind, "{}: kind", v.name);
                assert_eq!(
                    event.subject(&v.acct).ok(),
                    v.subject,
                    "{}: subject",
                    v.name
                );
            }
            _ => panic!(
                "{}: published {:?}, vector expects {:?}",
                v.name, produced, v.payload
            ),
        }
    }
}

#[test]
fn vector_payloads_round_trip_byte_exactly() {
    for v in load().vectors {
        let (Some(kind), Some(payload)) = (v.kind, &v.payload) else {
            continue;
        };
        let decoded = SessionEvent::decode(kind, payload.as_bytes())
            .unwrap_or_else(|e| panic!("{}: {e}", v.name));
        assert_eq!(decoded.to_bytes(), payload.as_bytes(), "{}", v.name);
        assert_eq!(Some(decoded), produce(&v), "{}", v.name);
    }
}

/// Unknown fields, unknown enum values, a missing `scope`, a failed turn without an error
/// class, an error class or detail on a turn that did not fail, prose in `detail`, and a
/// malformed `session_ref` are all refused.
#[test]
fn refused_vectors_are_refused() {
    let refused = load().refused;
    assert!(refused.len() >= 25);
    for r in refused {
        assert!(
            SessionEvent::decode(r.kind, r.payload.as_bytes()).is_err(),
            "{} was accepted: {}",
            r.name,
            r.payload
        );
    }
}

fn assert_no_private_bytes(label: &str, bytes: &[u8], forbidden: &[&str]) {
    let text = String::from_utf8_lossy(bytes);
    for needle in forbidden {
        assert!(
            !text.contains(needle),
            "{label}: payload carries private bytes {needle:?}: {text}"
        );
    }
}

/// Payloads never carry message text, tool arguments, credentials, or paths: the project
/// root and native session id reach the wire only inside the `session_ref` hash. The
/// planted values appear in the vectors' inputs (bind tuple, free-text exit reason, tool
/// arguments, message ids), so a mapper that copied any of them through would leak them.
#[test]
fn no_payload_carries_a_planted_secret_text_or_path() {
    let file = load();
    let planted = &file.planted;
    for v in &file.vectors {
        let forbidden = [
            planted.secret.as_str(),
            planted.text.as_str(),
            planted.path.as_str(),
            planted.project_root.as_str(),
            v.bind.project_root.as_str(),
            v.bind.session.as_str(),
        ];
        if let Some(payload) = &v.payload {
            assert_no_private_bytes(&v.name, payload.as_bytes(), &forbidden);
        }
        if let Some(event) = produce(v) {
            assert_no_private_bytes(&v.name, &event.to_bytes(), &forbidden);
        }
    }
    // Every adapter event kind, each carrying planted values wherever it holds a string.
    let leak = format!("{} {} {}", planted.text, planted.path, planted.secret);
    let binding = SessionBinding::new(
        HarnessIdentity::Opencode,
        &planted.project_root,
        &planted.secret,
        None,
    );
    let kinds = [
        AdapterEventKind::TurnStarted {
            turn_id: TurnId("t".into()),
        },
        AdapterEventKind::TurnEnded {
            turn_id: TurnId("t".into()),
            outcome: TurnOutcome::Failed,
        },
        AdapterEventKind::MessageAppended {
            message_id: MessageId(leak.clone()),
            usage: Some(ProviderUsage {
                input_tokens: 1,
                output_tokens: 1,
                cache_read_tokens: None,
                cache_write_tokens: None,
            }),
        },
        AdapterEventKind::ToolStarted {
            call_id: leak.clone(),
            tool: leak.clone(),
        },
        AdapterEventKind::ToolEnded {
            call_id: leak.clone(),
            succeeded: false,
        },
        AdapterEventKind::DeliveryLanded {
            delivery_id: DeliveryId(leak.clone()),
        },
        AdapterEventKind::Idle,
        AdapterEventKind::HostExited {
            reason: leak.clone(),
        },
    ];
    let forbidden = [
        planted.secret.as_str(),
        planted.text.as_str(),
        planted.path.as_str(),
        planted.project_root.as_str(),
    ];
    let mut published = 0;
    for kind in kinds {
        let event = AdapterEvent {
            session: SessionId(leak.clone()),
            sequence: 1,
            quality: Quality::Strong,
            source: FactSource::Hook,
            kind,
        };
        let observed = Observation {
            at_ms: 1,
            error_class: Some(ErrorClass::Harness),
            ..Observation::default()
        };
        if let Some(out) = from_adapter_event(&binding, &event, &observed) {
            published += 1;
            assert_no_private_bytes(out.kind().as_str(), &out.to_bytes(), &forbidden);
        }
    }
    assert_eq!(
        published, 4,
        "turn start, turn end, idle and host exit publish; nothing else does"
    );
}

/// A weak or absent turn-end signal never decides an outcome: without the adapter's
/// reconciled outcome nothing is published, and with one, the reconciled value wins over
/// the outcome field the weak event happens to carry.
#[test]
fn weak_turn_end_never_invents_an_outcome() {
    let binding = SessionBinding::new(HarnessIdentity::ClaudeCode, "/work/p", "s", None);
    for quality in [Quality::Weak, Quality::None] {
        for guessed in [
            TurnOutcome::Succeeded,
            TurnOutcome::Interrupted,
            TurnOutcome::Failed,
        ] {
            let event = AdapterEvent {
                session: SessionId("s".into()),
                sequence: 3,
                quality,
                source: FactSource::Heuristic,
                kind: AdapterEventKind::TurnEnded {
                    turn_id: TurnId("t".into()),
                    outcome: guessed,
                },
            };
            let unreconciled = Observation {
                at_ms: 10,
                ..Observation::default()
            };
            assert_eq!(
                from_adapter_event(&binding, &event, &unreconciled),
                None,
                "{quality:?} turn end with guessed {guessed:?} was published"
            );
            for reconciled in [TurnOutcome::Interrupted, TurnOutcome::Failed] {
                let observed = Observation {
                    at_ms: 10,
                    reconciled_outcome: Some(reconciled),
                    ..Observation::default()
                };
                let Some(SessionEvent::TurnEnded(ended)) =
                    from_adapter_event(&binding, &event, &observed)
                else {
                    panic!("a reconciled {quality:?} turn end must publish");
                };
                assert_eq!(ended.outcome, reconciled.into());
            }
        }
    }
    // A strong signal is the host's own definite report and stands on its own.
    let strong = AdapterEvent {
        session: SessionId("s".into()),
        sequence: 4,
        quality: Quality::Strong,
        source: FactSource::Protocol,
        kind: AdapterEventKind::TurnEnded {
            turn_id: TurnId("t".into()),
            outcome: TurnOutcome::Interrupted,
        },
    };
    let Some(SessionEvent::TurnEnded(ended)) = from_adapter_event(
        &binding,
        &strong,
        &Observation {
            at_ms: 11,
            ..Observation::default()
        },
    ) else {
        panic!("a strong turn end must publish");
    };
    assert_eq!(ended.outcome, TurnOutcome::Interrupted.into());
}

#[test]
fn session_ref_is_the_llm_runner_reference_over_the_verbatim_bind_tuple() {
    for (identity, name) in [
        (HarnessIdentity::Opencode, "opencode"),
        (HarnessIdentity::Pi, "pi"),
        (HarnessIdentity::ClaudeCode, "claude-code"),
        (HarnessIdentity::Codex, "codex"),
    ] {
        for root in ["/work/project", "/work/project/", "/work/./project"] {
            let expected = cortexkit_role_llm_runner::session_ref(name, root, "native-1");
            assert_eq!(
                SessionBinding::new(identity, root, "native-1", None)
                    .session_ref
                    .as_str(),
                expected
            );
            assert_eq!(
                serde_json::to_string(&identity).unwrap(),
                format!("\"{name}\"")
            );
        }
    }
    assert_ne!(
        SessionBinding::new(HarnessIdentity::Pi, "/work/project/", "n", None).session_ref,
        SessionBinding::new(HarnessIdentity::Pi, "/work/project", "n", None).session_ref,
        "a trailing slash names a different session"
    );
    assert!(serde_json::from_str::<SessionRef>("\"0123456789abcdef0123456789abcdef\"").is_ok());
}

#[test]
fn subjects_follow_the_flows_convention_and_refuse_non_token_accounts() {
    let expected = [
        (
            EventKind::TurnStarted,
            "ck.acme.event.thalamus-harness.turn_started.v1",
        ),
        (
            EventKind::TurnEnded,
            "ck.acme.event.thalamus-harness.turn_ended.v1",
        ),
        (EventKind::Idle, "ck.acme.event.thalamus-harness.idle.v1"),
        (
            EventKind::HostExited,
            "ck.acme.event.thalamus-harness.host_exited.v1",
        ),
    ];
    assert_eq!(EventKind::ALL.len(), expected.len());
    for (kind, subject_text) in expected {
        assert_eq!(subject("acme", kind).unwrap(), subject_text);
        assert_eq!(
            serde_json::to_string(&kind).unwrap(),
            format!("\"{}\"", kind.as_str())
        );
    }
    // Errors ride the failed turn or the host exit; there is no separate error event.
    assert!(serde_json::from_str::<EventKind>("\"session_error\"").is_err());
    for bad in ["", "a.b", "*", ">", "ac me", "acme\n"] {
        assert!(subject(bad, EventKind::Idle).is_err(), "{bad:?} accepted");
    }
}

#[test]
fn detail_is_a_machine_code_of_at_most_64_characters() {
    let longest = "a".repeat(64);
    assert_eq!(
        Detail::try_from(longest.as_str()).unwrap().as_str(),
        longest
    );
    assert!(Detail::try_from("http_429").is_ok());
    let too_long = "a".repeat(65);
    for bad in [
        "",
        "Http_429",
        "quota hit",
        "a-b",
        "/etc/passwd",
        too_long.as_str(),
    ] {
        assert!(Detail::try_from(bad).is_err(), "{bad:?} accepted");
    }
}
