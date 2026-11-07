//! Vectors for the harness session events contract, `v1` (`docs/harness-session-events.md`).
//! The expected payload bytes in `vectors/session-events-v1.json` were produced by a separate
//! script, not by this crate's serializer, so a change in field order, naming, optional-field
//! handling, or the `session_ref` or `turn_id` hashing shows up here as a byte mismatch.
use serde::Deserialize;
use std::collections::BTreeSet;
use thalamus_harness::session_events::{
    from_adapter_event, stream, subject, Detail, Ending, ErrorClass, EventKind, ExitReason,
    Observation, Outcome, Scope, ScopeOwner, ScopeRef, SessionBinding, SessionEvent, SessionRef,
    Source, TurnEnded, TurnToken, MODULE_ID,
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
}
impl From<&ObservationInput> for Observation {
    fn from(o: &ObservationInput) -> Self {
        Observation {
            at_ms: o.at_ms,
            ended_at_ms: o.ended_at_ms,
            reconciled_outcome: o.reconciled_outcome,
            error_class: o.error_class,
            detail: o.detail.clone(),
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
    SessionBinding::new(MODULE_ID, bind.harness, &bind.session, bind.scope.clone())
        .expect("v1 fixture identity")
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
    let exit_reasons: Vec<ExitReason> = file
        .vectors
        .iter()
        .filter_map(|vector| match &vector.adapter_event.kind {
            AdapterEventKind::HostExited { reason } => Some(*reason),
            _ => None,
        })
        .collect();
    for reason in [
        ExitReason::Exited,
        ExitReason::Killed,
        ExitReason::Stopped,
        ExitReason::TransportLost,
        ExitReason::AttachFailed,
        ExitReason::Unknown,
    ] {
        assert!(
            exit_reasons.contains(&reason),
            "no host-exit vector for {reason:?}"
        );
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
fn mapper_copies_each_host_exit_reason() {
    let binding = SessionBinding::new(MODULE_ID, HarnessIdentity::Pi, "pi-session-42", None)
        .expect("v1 fixture identity");
    for reason in [
        ExitReason::Exited,
        ExitReason::Killed,
        ExitReason::Stopped,
        ExitReason::TransportLost,
        ExitReason::AttachFailed,
        ExitReason::Unknown,
    ] {
        let event = AdapterEvent {
            session: SessionId("pi-session-42".into()),
            sequence: 1,
            quality: Quality::Strong,
            source: FactSource::Protocol,
            kind: AdapterEventKind::HostExited { reason },
        };
        let mapped = from_adapter_event(&binding, &event, &Observation::default())
            .expect("host exits publish");
        let SessionEvent::HostExited(mapped) = mapped else {
            panic!("host-exit adapter event mapped to another event kind");
        };
        assert_eq!(mapped.reason, reason);
    }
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
/// class, an error class or detail on a turn that did not fail, and any string outside its
/// shape (a raw host turn id, a path or prose in `turn_id`, scope owner, scope ref or
/// `detail`, a malformed `session_ref`) are all refused.
#[test]
fn refused_vectors_are_refused() {
    let refused = load().refused;
    assert!(refused.len() >= 40);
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

/// The host's turn id carried by a vector's adapter event, if it has one.
fn adapter_turn_id(event: &AdapterEvent) -> Option<&str> {
    match &event.kind {
        AdapterEventKind::TurnStarted { turn_id } | AdapterEventKind::TurnEnded { turn_id, .. } => {
            Some(&turn_id.0)
        }
        _ => None,
    }
}

/// Payloads never carry message text, tool arguments, credentials, or paths. The project
/// root and native session id reach the wire only inside the `session_ref` hash, and the
/// host's turn id only inside the `turn_id` hash. The planted values appear in the vectors'
/// inputs (project root, adapter turn ids, tool arguments, message ids), so a mapper that
/// copied any of them through would leak them.
#[test]
fn no_payload_carries_a_planted_secret_text_or_path() {
    let file = load();
    let planted = &file.planted;
    for v in &file.vectors {
        let mut forbidden = vec![
            planted.secret.as_str(),
            planted.text.as_str(),
            planted.path.as_str(),
            planted.project_root.as_str(),
            v.bind.project_root.as_str(),
            v.bind.session.as_str(),
        ];
        forbidden.extend(adapter_turn_id(&v.adapter_event));
        if let Some(payload) = &v.payload {
            assert_no_private_bytes(&v.name, payload.as_bytes(), &forbidden);
        }
        if let Some(event) = produce(v) {
            assert_no_private_bytes(&v.name, &event.to_bytes(), &forbidden);
        }
    }

    // Every adapter event kind, each carrying planted values wherever it holds a string,
    // including the turn id. The scope holds sentinel tokens, which are allowed on the wire.
    let leak = format!("{} {} {}", planted.text, planted.path, planted.secret);
    let scope = Scope::new("reserved:sentinel-owner", "sentinel-ref.01", 9).unwrap();
    let binding = SessionBinding::new(
        MODULE_ID,
        HarnessIdentity::Opencode,
        &planted.secret,
        Some(scope),
    )
    .expect("v1 fixture identity");
    let kinds = [
        AdapterEventKind::TurnStarted {
            turn_id: TurnId(leak.clone()),
        },
        AdapterEventKind::TurnEnded {
            turn_id: TurnId(leak.clone()),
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
            reason: ExitReason::Unknown,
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
            let bytes = out.to_bytes();
            assert_no_private_bytes(out.kind().as_str(), &bytes, &forbidden);
            let text = String::from_utf8(bytes).unwrap();
            assert!(text.contains(
                r#""scope":{"owner":"reserved:sentinel-owner","ref":"sentinel-ref.01","epoch":9}"#
            ));
        }
    }
    assert_eq!(
        published, 4,
        "turn start, turn end, idle and host exit publish; nothing else does"
    );

    // The strings that do reach the wire refuse a path or prose, on construction as on decode.
    // (A credential shaped like a plain token would fit a scope ref's alphabet; scope values
    // come from the daemon's scope binding, never from host output.)
    for value in [planted.path.as_str(), planted.text.as_str()] {
        assert!(
            TurnToken::try_from(value).is_err(),
            "turn_id accepted {value:?}"
        );
        assert!(
            ScopeRef::try_from(value).is_err(),
            "scope ref accepted {value:?}"
        );
        assert!(
            ScopeOwner::try_from(value).is_err(),
            "scope owner accepted {value:?}"
        );
        assert!(
            ScopeOwner::try_from(format!("reserved:{value}")).is_err(),
            "scope owner accepted reserved:{value:?}"
        );
        assert!(
            Detail::try_from(value).is_err(),
            "detail accepted {value:?}"
        );
        assert!(SessionRef::try_from(value.to_owned()).is_err());
        assert!(Scope::new("reserved:sentinel-owner", value, 1).is_err());
        assert!(Scope::new(value, "sentinel-ref", 1).is_err());
    }
}

/// `turn_id` pairs a turn's start and end: both events of one adapter turn carry the same
/// token, other turns and other sessions get different ones, and the host's id is not in it.
#[test]
fn turn_id_pairs_start_and_end_of_one_turn_and_hides_the_host_id() {
    let session = SessionBinding::new(MODULE_ID, HarnessIdentity::Pi, "pi-session-42", None)
        .expect("v1 fixture identity");
    let other_session = SessionBinding::new(MODULE_ID, HarnessIdentity::Pi, "pi-session-43", None)
        .expect("v1 fixture identity");
    let event = |binding: &SessionBinding, turn: &str, end: bool| {
        let kind = if end {
            AdapterEventKind::TurnEnded {
                turn_id: TurnId(turn.into()),
                outcome: TurnOutcome::Succeeded,
            }
        } else {
            AdapterEventKind::TurnStarted {
                turn_id: TurnId(turn.into()),
            }
        };
        let adapter = AdapterEvent {
            session: SessionId("s".into()),
            sequence: 1,
            quality: Quality::Strong,
            source: FactSource::Protocol,
            kind,
        };
        let observed = Observation {
            at_ms: 1,
            ..Observation::default()
        };
        match from_adapter_event(binding, &adapter, &observed) {
            Some(SessionEvent::TurnStarted(e)) => e.turn_id,
            Some(SessionEvent::TurnEnded(e)) => e.turn_id,
            other => panic!("unexpected {other:?}"),
        }
    };
    let turn = "pi:pi-session-42@pi-host:3";
    let started = event(&session, turn, false);
    assert_eq!(started, event(&session, turn, true));
    assert_ne!(started, event(&session, "pi:pi-session-42@pi-host:4", true));
    assert_ne!(started, event(&other_session, turn, true));
    assert_eq!(started, TurnToken::derive(&session.session_ref, turn));
    assert_eq!(started.as_str().len(), 32);
    assert!(!started.as_str().contains("pi-session-42"));
}

/// A turn's ending is one value, so the wire's cross-field rule (an error class exactly when
/// failed, a detail only when failed) holds for everything that can be built and encoded.
#[test]
fn every_encodable_turn_end_satisfies_the_failure_rule_and_decodes() {
    let session_ref = SessionRef::of(
        MODULE_ID,
        thalamus_harness::session_events::Harness::Codex,
        "n",
    );
    let endings = [
        Ending::Completed,
        Ending::Stopped,
        Ending::Failed {
            error_class: ErrorClass::Transport,
            detail: None,
        },
        Ending::Failed {
            error_class: ErrorClass::ProviderCapacity,
            detail: Some(Detail::try_from("http_529").unwrap()),
        },
    ];
    for ending in endings {
        let failed = ending.outcome() == Outcome::Failed;
        let event = SessionEvent::TurnEnded(TurnEnded {
            turn_id: TurnToken::derive(&session_ref, "t"),
            session_ref: session_ref.clone(),
            scope: None,
            harness: thalamus_harness::session_events::Harness::Codex,
            seq: u64::MAX,
            at_ms: 2,
            quality: thalamus_harness::session_events::Quality::Strong,
            source: Source::ProtocolEvent,
            ending,
            ended_at_ms: 1,
        });
        let bytes = event.to_bytes();
        let text = String::from_utf8(bytes.clone()).unwrap();
        assert_eq!(text.contains("\"error_class\""), failed, "{text}");
        if !failed {
            assert!(!text.contains("\"detail\""), "{text}");
        }
        assert!(text.contains("\"seq\":18446744073709551615"), "{text}");
        assert_eq!(
            SessionEvent::decode(EventKind::TurnEnded, &bytes).unwrap(),
            event
        );
    }
}

/// A weak or absent turn-end signal never decides an outcome: without the adapter's
/// reconciled outcome nothing is published, and with one, the reconciled value wins over
/// the outcome field the weak event happens to carry.
#[test]
fn weak_turn_end_never_invents_an_outcome() {
    let binding = SessionBinding::new(MODULE_ID, HarnessIdentity::ClaudeCode, "s", None)
        .expect("v1 fixture identity");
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
                assert_eq!(ended.ending.outcome(), reconciled.into());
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
    assert_eq!(ended.ending, Ending::Stopped);
}

#[test]
fn session_ref_is_the_llm_runner_reference_over_the_exact_inputs() {
    for (identity, name) in [
        (HarnessIdentity::Opencode, "opencode"),
        (HarnessIdentity::Pi, "pi"),
        (HarnessIdentity::ClaudeCode, "claude-code"),
        (HarnessIdentity::Codex, "codex"),
    ] {
        let expected =
            cortexkit_role_llm_runner::session_ref(&cortexkit_role_llm_runner::SessionIdentity {
                runner: "thalamus-harness",
                harness: name,
                session: "native-1",
            });
        assert_eq!(
            SessionBinding::new(MODULE_ID, identity, "native-1", None)
                .expect("v1 fixture identity")
                .session_ref
                .as_str(),
            expected
        );
        assert_eq!(
            serde_json::to_string(&identity).unwrap(),
            format!("\"{name}\"")
        );
    }
    // The publishing module's id is an input: another runner's session with the same
    // harness and session value has a different reference.
    assert_ne!(
        SessionBinding::new(MODULE_ID, HarnessIdentity::Pi, "n", None)
            .unwrap()
            .session_ref
            .as_str(),
        cortexkit_role_llm_runner::session_ref(&cortexkit_role_llm_runner::SessionIdentity {
            runner: "thalamus",
            harness: "pi",
            session: "n",
        }),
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
    // A turn's error is part of its turn_ended and an error outside any turn is part of
    // host_exited, so there is no separate error event.
    assert!(serde_json::from_str::<EventKind>("\"session_error\"").is_err());
    let longest = "a".repeat(63);
    assert!(subject(&longest, EventKind::Idle).is_ok());
    assert_eq!(stream("acme_2").unwrap(), "CK_ACME_2_EVENT");
    let too_long = "a".repeat(64);
    for bad in [
        "",
        "a.b",
        "*",
        ">",
        "ac me",
        "acme\n",
        "Acme",
        "ac-me",
        "_acme",
        too_long.as_str(),
    ] {
        assert!(subject(bad, EventKind::Idle).is_err(), "{bad:?} accepted");
        assert!(stream(bad).is_err(), "{bad:?} accepted");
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

#[test]
fn v1_harness_mapping_refuses_omp_and_preserves_published_values() {
    use thalamus_harness::session_events::Harness;
    assert_eq!(Harness::for_identity(HarnessIdentity::Omp), None);
    assert_eq!(
        SessionBinding::new(MODULE_ID, HarnessIdentity::Omp, "omp-session", None),
        None
    );
    for (identity, harness, name) in [
        (HarnessIdentity::Opencode, Harness::Opencode, "opencode"),
        (HarnessIdentity::Opencode2, Harness::Opencode2, "opencode2"),
        (HarnessIdentity::Pi, Harness::Pi, "pi"),
        (
            HarnessIdentity::ClaudeCode,
            Harness::ClaudeCode,
            "claude-code",
        ),
        (HarnessIdentity::Codex, Harness::Codex, "codex"),
    ] {
        assert_eq!(Harness::for_identity(identity), Some(harness));
        assert_eq!(harness.as_str(), name);
        let bytes = format!("\"{name}\"");
        assert_eq!(serde_json::to_string(&harness).unwrap(), bytes);
        assert_eq!(serde_json::from_str::<Harness>(&bytes).unwrap(), harness);
    }
    assert!(serde_json::from_str::<Harness>("\"omp\"").is_err());
}

#[test]
fn v1_decoder_refuses_omp_for_every_event_kind() {
    assert!(!VECTORS.contains("\"omp\""));
    assert!(!VECTORS.contains("\\\"omp\\\""));
    let mut tested = BTreeSet::new();
    for vector in load().vectors {
        let Some(payload) = vector.payload else {
            continue;
        };
        let kind = vector.kind.unwrap();
        let decoded = SessionEvent::decode(kind, payload.as_bytes()).unwrap();
        assert_eq!(decoded.to_bytes(), payload.as_bytes(), "{}", vector.name);
        let mut changed: serde_json::Value = serde_json::from_str(&payload).unwrap();
        changed["harness"] = serde_json::json!("omp");
        assert!(
            SessionEvent::decode(kind, &serde_json::to_vec(&changed).unwrap()).is_err(),
            "{} accepted omp",
            vector.name
        );
        tested.insert(kind.as_str());
    }
    assert_eq!(
        tested,
        EventKind::ALL
            .into_iter()
            .map(|kind| kind.as_str())
            .collect()
    );
}

/// A session's reference is computed over the runner that hosts it, so a Pi head hosted
/// by another runner gets the same reference that runner and every reader give that
/// session, not one computed over `thalamus-harness`.
#[test]
fn a_session_ref_names_the_runner_hosting_the_session() {
    let pi = SessionBinding::new("other-runner", HarnessIdentity::Pi, "pi-session-42", None)
        .expect("v1 fixture identity");
    assert_eq!(
        pi.session_ref.as_str(),
        cortexkit_role_llm_runner::session_ref(&cortexkit_role_llm_runner::SessionIdentity {
            runner: "other-runner",
            harness: "pi",
            session: "pi-session-42",
        })
    );
    let other = SessionBinding::new(MODULE_ID, HarnessIdentity::Pi, "pi-session-42", None)
        .expect("v1 fixture identity");
    assert_ne!(pi.session_ref, other.session_ref);
}
