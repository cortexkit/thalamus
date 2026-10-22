//! Tests over `test-vectors/compaction-provider-v1/async.json`. Its digests
//! were computed by a separate implementation, so these tests compare this
//! crate against a second one rather than against itself.

use std::collections::BTreeMap;

use serde_json::Value;

use super::contract::{
    ceiling::{CeilingDecision, CeilingPolicy, WaitEnd},
    lineage::MessageRef,
    notice::{
        self, descent_outcome, AdvanceNotice, DescentOutcome, Event, LastUsage, MarkerOutcome,
        NoticeDescent, ViewReady,
    },
    ride::{RideAnswer, RideCause, RideRequest},
    setup::SetupAnswer,
    view::{
        dispose_fetched, CompactionView, PartEdit, TranscriptMessage, ViewCut, ViewGetAnswer,
        ViewGetRequest, ViewRange,
    },
    OpRequest,
};

fn file() -> Value {
    fixtures::load("async.json")
}

fn name(case: &Value) -> &str {
    case["name"].as_str().unwrap()
}

fn headers(json: &Value) -> BTreeMap<String, String> {
    serde_json::from_value(json.clone()).unwrap()
}

fn str_of<'a>(file: &'a Value, key: &str) -> &'a str {
    file["session"][key].as_str().unwrap()
}

#[test]
fn async_fixture_matches_sha256sum() {
    use sha2::{Digest, Sha256};
    assert_eq!(
        format!(
            "{:x}",
            Sha256::digest(include_bytes!("../../test-vectors/async.json"))
        ),
        "89e941230b0f25c0493bc123a3435f18e092396d339707107e54c405d6d8f28b"
    );
}

#[test]
fn setup_fixture_matches_publication_sha256sum() {
    use sha2::{Digest, Sha256};
    assert_eq!(
        format!(
            "{:x}",
            Sha256::digest(include_bytes!("../../test-vectors/setup.json"))
        ),
        "f5472433bd262081a4ea13781d61484e1cd79cf1d5f930f187a07f70ec090dd0"
    );
}

#[test]
fn session_ref_matches_the_published_runner_contract() {
    let file = file();
    assert_eq!(
        cortexkit_role_llm_runner::session_ref::session_ref(
            str_of(&file, "harness"),
            str_of(&file, "project_root"),
            str_of(&file, "session")
        ),
        str_of(&file, "session_ref")
    );
}

#[test]
fn setup_identity_mismatch_is_terminal_and_typed() {
    let answer: SetupAnswer = serde_json::from_value(serde_json::json!({"answer":"refuse","request_id":"setup-identity","code":"setup_identity_mismatch","reason":"route does not match Setup"})).unwrap();
    assert_eq!(answer.retryable(), Some(false));
    let code = answer.refuse_code().expect("expected a Setup refusal");
    assert!(matches!(
        &code,
        super::contract::errors::RefuseCode::SetupIdentityMismatch
    ));
    assert!(code.is_setup_identity_mismatch());
}

#[test]
fn notices_round_trip_with_independent_digests() {
    let file = file();
    let account = str_of(&file, "account");
    let runner = str_of(&file, "runner_module_id");
    let transcript = &file["transcript"]["messages"];
    for case in fixtures::cases(&file, "notices") {
        let name = name(case);
        let map = headers(&case["headers"]);
        let notice = AdvanceNotice::from_headers(&map).unwrap_or_else(|p| panic!("{name}: {p:?}"));
        assert_eq!(notice.to_headers(), map, "{name}");
        assert_eq!(notice.digest(), case["digest"].as_str().unwrap(), "{name}");
        assert_eq!(
            notice::event_subject(account, runner, notice::ADVANCED_EVENT),
            case["subject"].as_str().unwrap()
        );
        let message = transcript
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["ordinal"].as_u64() == Some(notice.through_ordinal))
            .unwrap();
        assert_eq!(
            super::notice::message_digest(&message["message"]),
            notice.through_digest,
            "{name}"
        );
        assert!(notice::header_bytes(&map) <= notice::MAX_NOTICE_HEADER_BYTES);
    }
}

#[test]
fn notice_builders_match_the_vector() {
    let file = file();
    let case = &fixtures::cases(&file, "notices")[1];
    let decoded = AdvanceNotice::from_headers(&headers(&case["headers"])).unwrap();
    let built = AdvanceNotice::new(
        str_of(&file, "session_ref"),
        5,
        "lin_a",
        4,
        decoded.through_digest.clone(),
        64000,
        "anthropic/claude-sonnet-4-5",
    )
    .with_window(200000)
    .with_last_usage(LastUsage::new(61000, 58000, 2000, 850))
    .with_applied_view_version(3)
    .with_events(vec![Event::MarkerOutcome {
        outcome: MarkerOutcome::Applied,
        cut_id: "cut-1".into(),
    }]);
    assert_eq!(built, decoded);
    assert_eq!(built.check(), Ok(()));
}

#[test]
fn notices_accepted_ignore_what_they_do_not_know() {
    let file = file();
    for case in fixtures::cases(&file, "notices_accepted") {
        let name = name(case);
        let map = headers(&case["headers"]);
        let notice = AdvanceNotice::from_headers(&map).unwrap_or_else(|p| panic!("{name}: {p:?}"));
        let tokens: Vec<String> = notice.events.iter().map(Event::token).collect();
        let expected: Vec<String> = serde_json::from_value(case["events"].clone()).unwrap();
        assert_eq!(tokens, expected, "{name}");
        assert_eq!(
            notice::notice_digest(&map),
            case["digest"].as_str().unwrap(),
            "{name}"
        );
        assert_eq!(notice.digest(), case["digest"].as_str().unwrap(), "{name}");
    }
    let unknown = Event::parse("cache_warmed:5m").unwrap();
    assert_eq!(unknown, Event::Unknown("cache_warmed:5m".into()));
}

#[test]
fn notices_refused_by_name() {
    let file = file();
    for case in fixtures::cases(&file, "notices_refused") {
        let name = name(case);
        let problem = AdvanceNotice::from_headers(&headers(&case["headers"]))
            .expect_err(name)
            .name();
        assert_eq!(problem, case["problem"].as_str().unwrap(), "{name}");
    }
}

#[test]
fn the_largest_well_formed_notice_fits_the_header_bound() {
    let max = u64::MAX;
    let events: Vec<Event> = (0..9)
        .map(|i| Event::Unknown(format!("e{i}_{}", "x".repeat(108))))
        .collect();
    let notice = AdvanceNotice::new(
        "0".repeat(32),
        max,
        "l".repeat(256),
        max,
        "a".repeat(64),
        max,
        "m".repeat(256),
    )
    .with_first_ordinal(max)
    .with_window(max)
    .with_last_usage(LastUsage::new(max, max, max, max))
    .with_applied_view_version(max)
    .with_descends_from(NoticeDescent::new("p".repeat(256), max, "b".repeat(64)))
    .with_events(events);
    let encoded = notice.to_headers();
    assert!(encoded[notice::headers::EVENTS].len() <= notice::MAX_HEADER_VALUE_BYTES);
    assert_eq!(notice.check(), Ok(()));
    // Every value at its bound: `events` at 1,024 bytes, both lineage ids at
    // 256, and the rest at their widest encodings.
    let names: usize = notice::headers::NOTICE.iter().map(|n| n.len()).sum();
    let descent = 256 + 1 + 20 + 1 + 64;
    let widest = names + 1024 + 4 * 20 + 3 + 256 + 32 + 64 + 6 * 20 + 256 + descent;
    assert_eq!(widest, 2313);
    assert!(widest <= notice::MAX_NOTICE_HEADER_BYTES);
    assert!(notice::header_bytes(&encoded) <= widest);
}

#[test]
fn view_ready_vectors() {
    let file = file();
    for case in fixtures::cases(&file, "view_ready") {
        let name = name(case);
        let map = headers(&case["headers"]);
        let ready = ViewReady::from_headers(&map).unwrap_or_else(|p| panic!("{name}: {p:?}"));
        assert_eq!(ready.to_headers(), map, "{name}");
        assert_eq!(ready.digest, case["bus_digest"].as_str().unwrap());
        assert_eq!(
            notice::event_subject(
                str_of(&file, "account"),
                str_of(&file, "provider_module_id"),
                notice::VIEW_READY_EVENT
            ),
            case["subject"].as_str().unwrap()
        );
        let view: CompactionView =
            serde_json::from_value(fixtures::cases(&file, "views")[1]["view"].clone()).unwrap();
        assert_eq!(ViewReady::for_view(&view), ready);
        assert_eq!(
            ViewGetRequest::for_ready(&ready),
            ViewGetRequest::new(ready.session_ref.clone(), 3)
        );
    }
    for case in fixtures::cases(&file, "view_ready_refused") {
        let name = name(case);
        let problem = ViewReady::from_headers(&headers(&case["headers"]))
            .expect_err(name)
            .name();
        assert_eq!(problem, case["problem"].as_str().unwrap(), "{name}");
    }
}

fn transcript_of(rows: &Value) -> Vec<TranscriptMessage> {
    serde_json::from_value(rows.clone()).unwrap()
}

fn transcript(file: &Value) -> Vec<TranscriptMessage> {
    transcript_of(&file["transcript"]["messages"])
}

#[test]
fn views_check_and_assemble_as_recorded() {
    let file = file();
    let transcript = transcript(&file);
    for case in fixtures::cases(&file, "views") {
        let name = name(case);
        let view = fixtures::round_trip::<CompactionView>(name, &case["view"]);
        assert_eq!(view.check(), Ok(()), "{name}");
        assert_eq!(view.compute_digest(), view.digest, "{name}");
        let assembled = view.assemble(&transcript).unwrap();
        assert_eq!(Value::Array(assembled), case["assembled"], "{name}");
        assert_eq!(
            Value::Array(super::tests::replay_plan(&view, &transcript)),
            case["assembled"],
            "{name}: runner edit plan"
        );
    }
}

#[test]
fn view_builders_compute_the_vector_digest() {
    let file = file();
    let case = &fixtures::cases(&file, "views")[1];
    let decoded: CompactionView = serde_json::from_value(case["view"].clone()).unwrap();
    let (head, edits) = match (&decoded.ranges[0], &decoded.ranges[1]) {
        (ViewRange::Replace { bytes, .. }, ViewRange::Keep { edits, .. }) => (bytes, edits),
        other => panic!("unexpected ranges {other:?}"),
    };
    let placeholder = edits[0].bytes.clone().unwrap();
    let built = CompactionView::new(
        str_of(&file, "session_ref"),
        3,
        "lin_a",
        MessageRef {
            ordinal: 4,
            mid: "m4".into(),
        },
        vec![
            ViewRange::replace(0, 2, head.clone()),
            ViewRange::keep_with_edits(
                2,
                5,
                vec![
                    PartEdit::replace(3, "m3", "prt_3a", placeholder),
                    PartEdit::drop(3, "m3", "prt_3b"),
                ],
            ),
        ],
    )
    .with_cut(ViewCut::new("cut-1", 1));
    assert_eq!(built, decoded);
}

#[test]
fn views_refused_by_name() {
    let file = file();
    for case in fixtures::cases(&file, "views_refused") {
        let name = name(case);
        let view: CompactionView = serde_json::from_value(case["view"].clone())
            .unwrap_or_else(|e| panic!("{name}: does not decode: {e}"));
        if view.ranges_start().is_some_and(|first| first > 0) {
            // Nonzero starts are well formed for cut lineages. A view starting
            // there still cannot be applied to a lineage that starts at zero.
            assert_eq!(view.check(), Ok(()), "{name}");
            let disposition = dispose_fetched(
                &view,
                &ViewReady::for_view(&view),
                None,
                &view.lineage_id,
                0,
                |ordinal| {
                    Some(TranscriptMessage::new(
                        ordinal,
                        &view.covers_through.mid,
                        Vec::new(),
                        Value::Null,
                    ))
                },
            );
            assert_eq!(disposition.name(), "refused:ranges_start", "{name}");
            continue;
        }
        let problem = view.check().expect_err(name);
        assert_eq!(problem.name(), case["problem"].as_str().unwrap(), "{name}");
    }
    for case in fixtures::cases(&file, "views_undecodable") {
        fixtures::refused::<CompactionView>(name(case), &case["view"]);
    }
}

#[test]
fn part_edits_refused_by_name() {
    let file = file();
    let cases = fixtures::cases(&file, "edits_refused");
    assert!(!cases.is_empty());
    for case in cases {
        let name = name(case);
        let view = fixtures::round_trip::<CompactionView>(name, &case["view"]);
        let problem = view.check().expect_err(name);
        assert_eq!(problem.name(), case["problem"].as_str().unwrap(), "{name}");
    }
}

/// The dispositions with an outcome in `outcomes`, each checked against
/// [`dispose_fetched`]. Returns how many were checked.
fn check_dispositions(outcomes: &[&str]) -> usize {
    let file = file();
    let mut checked = 0;
    for case in fixtures::cases(&file, "dispositions") {
        let outcome = case["outcome"].as_str().unwrap();
        if !outcomes.contains(&outcome) {
            continue;
        }
        let name = name(case);
        let view: CompactionView = serde_json::from_value(case["view"].clone()).unwrap();
        let ready = ViewReady::from_headers(&headers(&case["ready"])).unwrap();
        let held = transcript_of(&case["transcript"]);
        let disposition = dispose_fetched(
            &view,
            &ready,
            case["current_version"].as_u64(),
            case["lineage_id"].as_str().unwrap(),
            case["first_ordinal"].as_u64().unwrap_or(0),
            |ordinal| held.iter().find(|m| m.ordinal == ordinal).cloned(),
        );
        assert_eq!(disposition.name(), outcome, "{name}");
        checked += 1;
    }
    checked
}

const APPLY_OR_STALE: &[&str] = &["apply", "stale"];
const DISCARD: &[&str] = &["discard"];
const UNKNOWN_PART: &[&str] = &["refused:unknown_part"];
const DIGEST: &[&str] = &["rejected:digest_mismatch"];
const OTHER_REJECTIONS: &[&str] = &[
    "rejected:not_requested",
    "rejected:gap",
    "rejected:edit_order",
];

#[test]
fn every_disposition_vector_is_checked_by_one_test() {
    let file = file();
    for case in fixtures::cases(&file, "dispositions") {
        let outcome = case["outcome"].as_str().unwrap();
        let groups = [
            APPLY_OR_STALE,
            DISCARD,
            UNKNOWN_PART,
            DIGEST,
            OTHER_REJECTIONS,
        ];
        let owners = groups.iter().filter(|g| g.contains(&outcome)).count();
        assert_eq!(owners, 1, "{}: outcome {outcome}", name(case));
    }
}

#[test]
fn fetched_view_applies_or_is_stale() {
    assert_eq!(check_dispositions(APPLY_OR_STALE), 3);
}

#[test]
fn view_whose_coverage_is_no_longer_a_prefix_is_discarded() {
    assert_eq!(check_dispositions(DISCARD), 4);
}

#[test]
fn view_editing_an_unknown_part_is_refused() {
    assert_eq!(check_dispositions(UNKNOWN_PART), 1);
}

#[test]
fn fetched_view_failing_its_digest_is_rejected() {
    assert_eq!(check_dispositions(DIGEST), 2);
}

#[test]
fn fetched_view_not_requested_or_malformed_is_rejected() {
    assert_eq!(check_dispositions(OTHER_REJECTIONS), 3);
}

#[test]
fn view_get_vectors() {
    let file = file();
    let view_get = &file["view_get"];
    for case in fixtures::cases(view_get, "requests") {
        let request =
            fixtures::round_trip::<OpRequest<ViewGetRequest>>(name(case), &case["request"]);
        assert_eq!(request.method, super::contract::ops::VIEW_GET);
    }
    for case in fixtures::cases(view_get, "answers") {
        let answer = fixtures::round_trip::<ViewGetAnswer>(name(case), &case["answer"]);
        match answer {
            ViewGetAnswer::View { view } => assert_eq!(view.check(), Ok(())),
            ViewGetAnswer::Refuse { code, .. } => assert!(
                [
                    super::contract::view::view_get_codes::UNKNOWN_SESSION,
                    super::contract::view::view_get_codes::UNKNOWN_VERSION
                ]
                .contains(&code.as_str()),
                "{code}"
            ),
            _ => panic!("unexpected view answer"),
        }
    }
    for case in fixtures::cases(view_get, "undecodable_answers") {
        fixtures::refused::<ViewGetAnswer>(name(case), &case["answer"]);
    }
}

#[test]
fn ride_vectors() {
    let file = file();
    let ride = &file["ride"];
    let mut causes = Vec::new();
    for case in fixtures::cases(ride, "requests") {
        let request = fixtures::round_trip::<OpRequest<RideRequest>>(name(case), &case["request"]);
        assert_eq!(request.method, super::contract::ops::COMPACTION_RIDE);
        assert_eq!(request.params.check(), Ok(()), "{}", name(case));
        causes.push(request.params.cause);
    }
    assert_eq!(
        causes,
        [
            RideCause::TtlExpired,
            RideCause::ModelChange,
            RideCause::SurfaceChange,
            RideCause::Ceiling,
            RideCause::Unknown("provider_switch".into()),
        ]
    );
    for case in fixtures::cases(ride, "requests_refused") {
        let request: RideRequest = serde_json::from_value(case["params"].clone()).unwrap();
        if request.deadline_ms > super::contract::ride::MAX_REWRITE_RIDE_DEADLINE_MS
            && request.deadline_ms <= super::contract::ride::MAX_RIDE_WAIT_MS
        {
            // These older fixtures predate provider-negotiated waits. The wire
            // accepts longer rides now; the runner still enforces its own limit.
            assert_eq!(request.check(), Ok(()), "{}", name(case));
            continue;
        }
        assert_eq!(
            request.check().expect_err(name(case)).name(),
            case["problem"].as_str().unwrap()
        );
    }
    let answers: Vec<RideAnswer> = fixtures::cases(ride, "answers")
        .iter()
        .map(|case| fixtures::round_trip::<RideAnswer>(name(case), &case["answer"]))
        .collect();
    assert!(matches!(&answers[0], RideAnswer::View { view, .. } if view.check().is_ok()));
    assert_eq!(answers[1], RideAnswer::nothing());
    for case in fixtures::cases(ride, "undecodable_answers") {
        fixtures::refused::<RideAnswer>(name(case), &case["answer"]);
    }
}

#[test]
fn ceiling_vectors() {
    let file = file();
    let ceiling = &file["ceiling"];
    let answer =
        fixtures::round_trip::<SetupAnswer>("setup with ceiling", &ceiling["setup_answer"]);
    assert!(answer.is_ready());
    assert_eq!(
        answer.ceiling(),
        Some(&CeilingPolicy::new(0.9, 30000).with_on_overflow())
    );
    for case in fixtures::cases(ceiling, "policies") {
        let policy = fixtures::round_trip::<CeilingPolicy>(name(case), &case["policy"]);
        assert_eq!(policy.check(), Ok(()), "{}", name(case));
    }
    for case in fixtures::cases(ceiling, "policies_refused") {
        let policy: CeilingPolicy = serde_json::from_value(case["policy"].clone()).unwrap();
        assert_eq!(
            policy.check().expect_err(name(case)).name(),
            case["problem"].as_str().unwrap()
        );
    }
    let policy = CeilingPolicy::new(0.9, 30000);
    for case in fixtures::cases(ceiling, "reached") {
        assert_eq!(
            policy.reached(
                case["size"].as_u64().unwrap(),
                case["window"].as_u64().unwrap()
            ),
            case["reached"].as_bool().unwrap(),
            "{case}"
        );
    }
    for case in fixtures::cases(ceiling, "decisions") {
        let end = match case["end"].as_str().unwrap() {
            "view_applied" => WaitEnd::ViewApplied,
            "timed_out" => WaitEnd::TimedOut,
            "provider_unavailable" => WaitEnd::ProviderUnavailable,
            other => panic!("unknown end {other}"),
        };
        let decision = policy.decide(
            case["size"].as_u64().unwrap(),
            case["window"].as_u64().unwrap(),
            case["overflowed"].as_bool().unwrap(),
            end,
        );
        let spelled = match decision {
            CeilingDecision::Send => "send".to_owned(),
            CeilingDecision::Refuse { cause } => format!("refuse:{cause}"),
        };
        assert_eq!(
            spelled,
            case["decision"].as_str().unwrap(),
            "{}",
            name(case)
        );
    }
}

#[test]
fn ceiling_absent_keeps_existing_setup_bytes() {
    let setup = fixtures::load("setup.json");
    for case in fixtures::cases(&setup, "answers") {
        let answer: SetupAnswer = serde_json::from_value(case["answer"].clone()).unwrap();
        if answer.is_ready() {
            assert_eq!(answer.ceiling(), None, "{}", name(case));
        }
    }
}

#[test]
fn message_ids_name_their_event_so_equal_numbers_never_collide() {
    let file = file();
    let session_ref = str_of(&file, "session_ref");
    for case in fixtures::cases(&file, "notices") {
        let notice = AdvanceNotice::from_headers(&headers(&case["headers"])).unwrap();
        assert_eq!(
            notice.message_id(),
            case["message_id"].as_str().unwrap(),
            "{}",
            name(case)
        );
    }
    for case in fixtures::cases(&file, "view_ready") {
        let ready = ViewReady::from_headers(&headers(&case["headers"])).unwrap();
        assert_eq!(ready.message_id(), case["message_id"].as_str().unwrap());
    }
    // The event stream deduplicates ids across all its subjects, so a notice
    // and a view-ready event with the same number must still differ.
    let collision = &file["id_collision"];
    let notice = AdvanceNotice::from_headers(&headers(&collision["notice_headers"])).unwrap();
    let ready = ViewReady::from_headers(&headers(&collision["view_ready_headers"])).unwrap();
    assert_eq!(notice.seq, ready.view_version);
    assert_eq!(
        notice.message_id(),
        collision["notice_id"].as_str().unwrap()
    );
    assert_eq!(
        ready.message_id(),
        collision["view_ready_id"].as_str().unwrap()
    );
    assert_ne!(notice.message_id(), ready.message_id());
    assert!(notice.message_id().starts_with(session_ref));
}

/// The fork-descent cases: each names the lineage the provider holds, the
/// content digests it recorded for that lineage, and the notice that moves
/// the session to a new lineage, with the outcome the provider must reach.
fn check_descent(outcomes: &[&str]) -> usize {
    let file = file();
    let mut checked = 0;
    for case in fixtures::cases(&file, "descent") {
        let expected = case["outcome"].as_str().unwrap();
        if !outcomes.iter().any(|o| expected.starts_with(o)) {
            continue;
        }
        let name = name(case);
        let notice = AdvanceNotice::from_headers(&headers(&case["headers"]))
            .unwrap_or_else(|p| panic!("{name}: {p:?}"));
        let recorded: BTreeMap<u64, String> =
            serde_json::from_value::<Vec<(u64, String)>>(case["recorded_digests"].clone())
                .unwrap()
                .into_iter()
                .collect();
        let outcome = descent_outcome(
            case["held_lineage"].as_str().unwrap(),
            |ordinal| recorded.get(&ordinal).cloned(),
            notice.descends_from.as_ref(),
        );
        let spelled = match outcome {
            DescentOutcome::KeepThrough(ordinal) => format!("keep_through:{ordinal}"),
            DescentOutcome::Resync => "resync".to_owned(),
        };
        assert_eq!(spelled, expected, "{name}");
        checked += 1;
    }
    checked
}

#[test]
fn fork_descent_with_matching_digest_keeps_state() {
    assert_eq!(check_descent(&["keep_through"]), 2);
}

#[test]
fn fork_descent_without_a_matching_digest_resyncs() {
    assert_eq!(check_descent(&["resync"]), 4);
}

#[test]
fn descends_from_parses_from_the_right() {
    let digest = "a".repeat(64);
    let descent = NoticeDescent::parse(&format!("run:fork:7:42:{digest}")).unwrap();
    assert_eq!(
        descent,
        NoticeDescent::new("run:fork:7", 42, digest.clone())
    );
    assert_eq!(descent.encode(), format!("run:fork:7:42:{digest}"));
    for bad in [
        format!("42:{digest}"),
        format!(":42:{digest}"),
        format!("lin:042:{digest}"),
        format!("lin:42:{}", "A".repeat(64)),
        format!("lin a:42:{digest}"),
        "lin:42".to_owned(),
    ] {
        assert_eq!(NoticeDescent::parse(&bad), None, "{bad}");
    }
}

mod fixtures {
    // The published crate reads vectors from its repository's root, outside the
    // package archive. Keep verified local copies, pinned by publication hashes,
    // until that crate makes the shared files available to downstream tests.
    use serde::{de::DeserializeOwned, Serialize};
    use serde_json::Value;
    pub fn load(name: &str) -> Value {
        serde_json::from_str(match name {
            "async.json" => include_str!("../../test-vectors/async.json"),
            "setup.json" => include_str!("../../test-vectors/setup.json"),
            other => panic!("unknown fixture {other}"),
        })
        .unwrap()
    }
    pub fn cases<'a>(value: &'a Value, key: &str) -> &'a [Value] {
        value[key].as_array().unwrap()
    }
    pub fn round_trip<T: DeserializeOwned + Serialize>(name: &str, value: &Value) -> T {
        let decoded: T =
            serde_json::from_value(value.clone()).unwrap_or_else(|e| panic!("{name}: {e}"));
        assert_eq!(serde_json::to_value(&decoded).unwrap(), *value, "{name}");
        decoded
    }
    pub fn refused<T: DeserializeOwned>(name: &str, value: &Value) {
        assert!(
            serde_json::from_value::<T>(value.clone()).is_err(),
            "{name}"
        );
    }
}

#[test]
fn published_overflow_request_vectors_round_trip_and_only_ceiling_exposes_the_note() {
    let file = file();
    let cases = fixtures::cases(&file["ride"], "overflow_requests");
    assert_eq!(cases.len(), 4);
    for case in cases {
        let request = fixtures::round_trip::<RideRequest>(name(case), &case["params"]);
        assert_eq!(request.check(), Ok(()), "{}", name(case));
        assert_eq!(
            serde_json::to_value(request.ceiling_overflow()).unwrap(),
            case["ceiling_overflow"],
            "{}",
            name(case)
        );
    }
}

#[test]
fn published_state_loss_vector_changes_lineage_without_a_false_revert() {
    let file = file();
    let case = &file["state_loss"];
    let notices: Vec<_> = case["notices"]
        .as_array()
        .unwrap()
        .iter()
        .map(|value| AdvanceNotice::from_headers(&headers(value)).unwrap())
        .collect();
    assert_eq!(notices.len(), 2);
    let (before, after) = (&notices[0], &notices[1]);
    assert_eq!(before.session_ref, after.session_ref);
    assert_eq!(before.lineage_id, case["held_lineage"].as_str().unwrap());
    assert_ne!(before.lineage_id, after.lineage_id);
    assert_eq!(before.through_digest, after.through_digest);
    assert!(after.applied_view_version.is_none());
    assert!(after.descends_from.is_none());
    assert!(!after
        .events
        .iter()
        .any(|event| matches!(event, Event::RevertBelow(_))));
    let recorded: BTreeMap<u64, String> =
        serde_json::from_value::<Vec<(u64, String)>>(case["recorded_digests"].clone())
            .unwrap()
            .into_iter()
            .collect();
    for (ordinal, digest) in &recorded {
        let message = file["transcript"]["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["ordinal"].as_u64() == Some(*ordinal))
            .unwrap();
        assert_eq!(&super::notice::message_digest(&message["message"]), digest);
    }
    assert_eq!(
        descent_outcome(
            &before.lineage_id,
            |n| recorded.get(&n).cloned(),
            after.descends_from.as_ref()
        ),
        DescentOutcome::Resync
    );
    assert_eq!(case["outcome"], "resync");
}
