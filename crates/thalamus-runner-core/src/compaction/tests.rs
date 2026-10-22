use super::{
    contract::{
        ceiling::CeilingPolicy,
        notice::{Event, MarkerOutcome, ViewReady},
        ride::{RideAnswer, RideCause, RideRequest},
        view::{CompactionView, PartEdit, ViewCut, ViewDisposition, ViewRange},
    },
    rides::{Action, Clock, Machine, RideCall},
    store::{Step, MIGRATIONS, NAMESPACE},
    *,
};
use crate::{NewPart, PartKind, TagLedger};
use cortexkit_role_compaction_provider::lineage::MessageRef;
use cortexkit_store::{Isolation, SqliteStore, StorageBackend, StorageDescriptor};
use serde_json::json;
use std::{
    cell::Cell,
    future::{ready, Future},
    sync::Arc,
    task::{Context, Poll, Waker},
};

pub(super) const SESSION: &str = "357f07b24fd03982c83220c3c73f52fd";
pub(super) fn open(dir: &std::path::Path) -> Arc<SqliteStore> {
    Arc::new(
        cortexkit_store::open_sqlite(&StorageDescriptor {
            module_id: "runner-async-tests".into(),
            storage_namespace: "runner-async-tests".into(),
            isolation: Isolation::Module,
            backend: StorageBackend::Sqlite {
                path: dir.join("store.db").to_string_lossy().into_owned(),
            },
        })
        .unwrap(),
    )
}
pub(super) fn scratch() -> tempfile::TempDir {
    tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR")).unwrap()
}
pub(super) fn transcript() -> Vec<Transcript> {
    (0..3)
        .map(|n| Transcript {
            ordinal: n,
            mid: format!("m{n}"),
            role: "user".into(),
            completed_turn: true,
            parts: vec![Part {
                key: format!("p{n}"),
                bytes: format!("text{n}"),
            }],
        })
        .collect()
}
fn view(version: u64, ranges: Vec<ViewRange>) -> CompactionView {
    CompactionView::new(
        SESSION,
        version,
        "lineage",
        MessageRef {
            ordinal: 2,
            mid: "m2".into(),
        },
        ranges,
    )
}
pub(super) fn kept(version: u64) -> CompactionView {
    view(version, vec![ViewRange::keep(0, 3)])
}
#[derive(Default)]
pub(super) struct Host {
    split: bool,
    role_order: bool,
}
impl Harness for Host {
    fn is_signed_reasoning(&self, part: &Part) -> bool {
        part.bytes == "signed"
    }
    fn is_text(&self, part: &Part) -> bool {
        part.bytes.starts_with("text")
    }
    fn requires_tag(&self, _: &Part) -> bool {
        // These plan-validation fixtures deliberately omit ledger admission. The
        // readiness tests use a strict harness with the production default.
        false
    }
    fn tool_pair_split(&self, _: &[Transcript], _: &Plan) -> bool {
        self.split
    }
    fn role_order_broken(&self, _: &[Transcript], _: &Plan) -> bool {
        self.role_order
    }
}
pub(super) fn step(
    engine: &Engine,
    ledger: &TagLedger,
    transcript: &[Transcript],
    host: &Host,
    policy: SignedPolicy,
) -> Boundary {
    engine
        .step(Step {
            lineage: "lineage",
            transcript,
            ledger,
            render_tags: true,
            provider: "test",
            render_assistant_text_tags: false,
            harness: host,
            signed_policy: policy,
            revert_below: 2,
        })
        .unwrap()
}
pub(super) fn notice(engine: &Engine) -> contract::notice::AdvanceNotice {
    engine
        .record_notice(NoticeInput {
            lineage: "lineage",
            descent: None,
            through_ordinal: 2,
            message: &json!({"role":"user","content":{"a":1,"b":2}}),
            est_tokens: 12,
            model: "model",
            window: Some(100),
            last_usage: None,
        })
        .unwrap()
}

#[test]
fn notice_floor_survives_reopen_and_never_reuses_pre_restore_message_ids() {
    let dir = scratch();
    let db = open(dir.path());
    let engine = crate::test_support::engine(db.clone(), SESSION).unwrap();
    let published: Vec<_> = (0..20).map(|_| notice(&engine).message_id()).collect();
    drop(engine);
    db.with_conn_fenced(|conn| {
        conn.execute(
            "UPDATE runner_compaction_state SET seq='5' WHERE session=?1",
            [SESSION],
        )?;
        Ok(())
    })
    .unwrap();
    let engine = crate::test_support::engine(db.clone(), SESSION).unwrap();
    engine.reset_after_state_loss().unwrap();
    engine.raise_notice_floor(1000).unwrap();
    assert!(engine.unpublished().unwrap().is_empty());
    drop(engine);
    let engine = crate::test_support::engine(db, SESSION).unwrap();
    let next = notice(&engine);
    assert_eq!(next.seq, 1001);
    assert!(!published.contains(&next.message_id()));
    engine.raise_notice_floor(999).unwrap();
    assert_eq!(notice(&engine).seq, 1002);
}

#[test]
fn state_loss_resets_view_without_false_revert_and_reserves_tag_floor() {
    let dir = scratch();
    let db = open(dir.path());
    let ledger = crate::test_support::ledger(db.clone()).unwrap();
    let engine = crate::test_support::engine(db.clone(), SESSION).unwrap();
    let kind = PartKind::new(PartKind::TEXT).unwrap();
    let tag = ledger
        .assign(
            SESSION,
            "lineage",
            NewPart {
                mid: "old",
                part: 0,
                kind: &kind,
                digest: "old-digest",
                content: "old",
            },
        )
        .unwrap();
    let v = kept(1);
    engine
        .intake(&ViewReady::for_view(&v), &v, "lineage", &transcript(), 2)
        .unwrap();
    assert!(matches!(
        step(
            &engine,
            &ledger,
            &transcript(),
            &Host::default(),
            SignedPolicy::Refuse
        ),
        Boundary::View { version: 1, .. }
    ));
    ledger.reset_after_state_loss(SESSION, 1000).unwrap();
    engine.reset_after_state_loss().unwrap();
    let late = kept(2);
    assert_eq!(
        engine
            .intake(
                &ViewReady::for_view(&late),
                &late,
                "recovered",
                &transcript(),
                0
            )
            .unwrap(),
        ViewDisposition::Discard
    );
    assert!(ledger.resolve(SESSION, tag, None).is_err());
    let next = ledger
        .assign(
            SESSION,
            "recovered",
            NewPart {
                mid: "new",
                part: 0,
                kind: &kind,
                digest: "new-digest",
                content: "new",
            },
        )
        .unwrap();
    assert_eq!(next.number(), 1001);
    let input = Step {
        lineage: "recovered",
        transcript: &transcript(),
        ledger: &ledger,
        render_tags: false,
        provider: "test",
        render_assistant_text_tags: false,
        harness: &Host::default(),
        signed_policy: SignedPolicy::Refuse,
        revert_below: 0,
    };
    assert_eq!(engine.step(input).unwrap(), Boundary::Initial);
    let notice = engine
        .record_notice(NoticeInput {
            lineage: "recovered",
            descent: None,
            through_ordinal: 2,
            message: &json!({"role":"assistant","content":"m2"}),
            est_tokens: 3,
            model: "model",
            window: Some(100),
            last_usage: None,
        })
        .unwrap();
    assert!(notice.descends_from.is_none());
    assert!(notice.applied_view_version.is_none());
    assert!(notice.events.is_empty());
    drop(engine);
    assert_eq!(ledger.high_water(SESSION).unwrap(), 1001);
    let engine = crate::test_support::engine(db, SESSION).unwrap();
    assert!(engine
        .unpublished()
        .unwrap()
        .iter()
        .all(|n| n.events.is_empty()));
}

#[test]
fn prefix_mismatch_is_discarded_before_persistence() {
    let dir = scratch();
    let db = open(dir.path());
    let engine = crate::test_support::engine(db.clone(), SESSION).unwrap();
    let ledger = crate::test_support::ledger(db).unwrap();
    let view = kept(1);
    let mut messages = transcript();
    messages.pop();
    assert_eq!(
        engine
            .intake(&ViewReady::for_view(&view), &view, "lineage", &messages, 2)
            .unwrap(),
        ViewDisposition::Discard
    );
    assert_eq!(
        step(
            &engine,
            &ledger,
            &messages,
            &Host::default(),
            SignedPolicy::StripCompletedOrDefer
        ),
        Boundary::Initial
    );
    assert_eq!(
        engine
            .record_notice(NoticeInput {
                lineage: "lineage",
                descent: None,
                through_ordinal: 1,
                message: &json!({"role":"user","content":"text1"}),
                est_tokens: 12,
                model: "model",
                window: Some(100),
                last_usage: None
            })
            .unwrap()
            .events
            .iter()
            .map(Event::token)
            .collect::<Vec<_>>(),
        ["revert_below:2", "view_discarded:1"]
    );
}

#[test]
fn wal_before_render_and_reopen_repeats_acknowledgement() {
    let dir = scratch();
    let db = open(dir.path());
    let ledger = crate::test_support::ledger(db.clone()).unwrap();
    let engine = crate::test_support::engine(db.clone(), SESSION).unwrap();
    let view = kept(1);
    engine
        .intake(
            &ViewReady::for_view(&view),
            &view,
            "lineage",
            &transcript(),
            2,
        )
        .unwrap();
    assert_eq!(
        notice(&engine).applied_view_version,
        None,
        "staging must not acknowledge application"
    );
    let first = step(
        &engine,
        &ledger,
        &transcript(),
        &Host::default(),
        SignedPolicy::StripCompletedOrDefer,
    );
    assert!(matches!(first, Boundary::View { version: 1, .. }));
    let durable: Option<String> = db
        .with_read(|conn| {
            conn.query_row(
                "SELECT applied_version FROM runner_compaction_state WHERE session=?1",
                [SESSION],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert_eq!(
        durable.as_deref(),
        Some("1"),
        "render escaped before its durable acknowledgement"
    );
    assert_eq!(
        notice(&engine).applied_view_version,
        Some(1),
        "render escaped before its durable acknowledgement"
    );
    drop(engine);
    drop(ledger);
    drop(db);
    let db = open(dir.path());
    let ledger = crate::test_support::ledger(db.clone()).unwrap();
    let engine = crate::test_support::engine(db, SESSION).unwrap();
    assert_eq!(
        step(
            &engine,
            &ledger,
            &transcript(),
            &Host::default(),
            SignedPolicy::StripCompletedOrDefer
        ),
        first
    );
    assert_eq!(notice(&engine).applied_view_version, Some(1));
    let saved = engine.unpublished().unwrap();
    assert_eq!(saved.len(), 3);
    assert_eq!(saved[0].seq, 1);
    assert_eq!(saved[2].seq, 3);
    engine.published(1).unwrap();
    assert_eq!(engine.unpublished().unwrap().len(), 2);
}

#[test]
fn failed_persistence_never_returns_a_renderable_plan() {
    let dir = scratch();
    let db = open(dir.path());
    let ledger = crate::test_support::ledger(db.clone()).unwrap();
    let engine = crate::test_support::engine(db.clone(), SESSION).unwrap();
    let view = kept(1);
    engine
        .intake(
            &ViewReady::for_view(&view),
            &view,
            "lineage",
            &transcript(),
            2,
        )
        .unwrap();
    db.with_conn_fenced(|conn| conn.execute_batch("CREATE TRIGGER fail_apply BEFORE UPDATE ON runner_compaction_state BEGIN SELECT RAISE(ABORT, 'disk full'); END")).unwrap();
    assert!(engine
        .step(Step {
            lineage: "lineage",
            transcript: &transcript(),
            ledger: &ledger,
            render_tags: false,
            provider: "test",
            render_assistant_text_tags: false,
            harness: &Host::default(),
            signed_policy: SignedPolicy::StripCompletedOrDefer,
            revert_below: 2
        })
        .is_err());
}

#[test]
fn discarded_applied_view_falls_back_to_initial_until_a_newer_view() {
    let dir = scratch();
    let db = open(dir.path());
    let ledger = crate::test_support::ledger(db.clone()).unwrap();
    let engine = crate::test_support::engine(db, SESSION).unwrap();
    let view = kept(3);
    engine
        .intake(
            &ViewReady::for_view(&view),
            &view,
            "lineage",
            &transcript(),
            2,
        )
        .unwrap();
    step(
        &engine,
        &ledger,
        &transcript(),
        &Host::default(),
        SignedPolicy::StripCompletedOrDefer,
    );
    let truncated = &transcript()[..2];
    assert_eq!(
        step(
            &engine,
            &ledger,
            truncated,
            &Host::default(),
            SignedPolicy::StripCompletedOrDefer
        ),
        Boundary::Initial
    );
    let n = notice(&engine);
    assert_eq!(n.applied_view_version, None);
    assert_eq!(
        n.events.iter().map(Event::token).collect::<Vec<_>>(),
        ["revert_below:2", "view_discarded:3"]
    );
    assert_eq!(
        engine
            .intake(
                &ViewReady::for_view(&view),
                &view,
                "lineage",
                &transcript(),
                2
            )
            .unwrap(),
        ViewDisposition::Stale
    );
}

#[test]
fn replacement_bytes_are_final_and_only_kept_text_gets_tags() {
    let dir = scratch();
    let db = open(dir.path());
    let ledger = crate::test_support::ledger(db.clone()).unwrap();
    let engine = crate::test_support::engine(db, SESSION).unwrap();
    let transcript = transcript();
    for entry in &transcript {
        ledger
            .assign(
                SESSION,
                "lineage",
                NewPart {
                    mid: &entry.mid,
                    part: 0,
                    kind: &PartKind::new("text").unwrap(),
                    digest: &crate::part_digest(&entry.parts[0].bytes),
                    content: &entry.parts[0].bytes,
                },
            )
            .unwrap();
    }
    let bytes = "[ {\"text\": \"unaltered\"} ]";
    let part_bytes = "{ \"type\":\"tool\", \"state\":{\"output\":\"short\"} }";
    let view = view(
        1,
        vec![
            ViewRange::replace(0, 1, bytes),
            ViewRange::keep_with_edits(1, 3, vec![PartEdit::replace(1, "m1", "p1", part_bytes)]),
        ],
    );
    engine
        .intake(
            &ViewReady::for_view(&view),
            &view,
            "lineage",
            &transcript,
            2,
        )
        .unwrap();
    let Boundary::View { plan, .. } = step(
        &engine,
        &ledger,
        &transcript,
        &Host::default(),
        SignedPolicy::StripCompletedOrDefer,
    ) else {
        panic!()
    };
    assert_eq!(
        plan.edits,
        vec![
            Edit::ReplaceRange {
                from: 0,
                to: 1,
                bytes: bytes.into()
            },
            Edit::ReplacePart {
                mid: "m1".into(),
                part: "p1".into(),
                bytes: part_bytes.into()
            },
            Edit::PrependTag {
                mid: "m2".into(),
                part: "p2".into(),
                text: "§3§ ".into()
            }
        ]
    );
}

#[test]
fn drop_unknown_part_tool_pair_and_role_order_are_distinct() {
    let dir = scratch();
    let db = open(dir.path());
    let ledger = crate::test_support::ledger(db.clone()).unwrap();
    let engine = crate::test_support::engine(db, SESSION).unwrap();
    let bad = view(
        1,
        vec![ViewRange::keep_with_edits(
            0,
            3,
            vec![PartEdit::drop(1, "m1", "missing")],
        )],
    );
    assert_eq!(
        engine
            .intake(
                &ViewReady::for_view(&bad),
                &bad,
                "lineage",
                &transcript(),
                2
            )
            .unwrap(),
        ViewDisposition::Refuse("unknown_part")
    );
    for (version, host, reason) in [
        (
            2,
            Host {
                split: true,
                role_order: false,
            },
            "tool_pair_split",
        ),
        (
            3,
            Host {
                split: false,
                role_order: true,
            },
            "role_order",
        ),
    ] {
        let v = kept(version);
        engine
            .intake(&ViewReady::for_view(&v), &v, "lineage", &transcript(), 2)
            .unwrap();
        assert_eq!(
            step(
                &engine,
                &ledger,
                &transcript(),
                &host,
                SignedPolicy::StripCompletedOrDefer
            ),
            Boundary::Initial
        );
        assert!(notice(&engine)
            .events
            .iter()
            .any(|e| e.token() == format!("view_refused:{version}:{reason}")));
    }
    let v = view(
        4,
        vec![ViewRange::keep_with_edits(
            0,
            3,
            vec![PartEdit::drop(1, "m1", "p1")],
        )],
    );
    engine
        .intake(&ViewReady::for_view(&v), &v, "lineage", &transcript(), 2)
        .unwrap();
    let Boundary::View { plan, .. } = step(
        &engine,
        &ledger,
        &transcript(),
        &Host::default(),
        SignedPolicy::StripCompletedOrDefer,
    ) else {
        panic!()
    };
    assert_eq!(
        plan.edits,
        vec![Edit::RemovePart {
            mid: "m1".into(),
            part: "p1".into()
        }]
    );
}

#[test]
fn signed_reasoning_strips_completed_defers_live_and_can_refuse() {
    for (completed, policy, expected) in [
        (
            true,
            SignedPolicy::StripCompletedOrDefer,
            "view_companion:1:strip_signed_reasoning",
        ),
        (
            false,
            SignedPolicy::StripCompletedOrDefer,
            "view_deferred:1:signed_reasoning",
        ),
        (
            true,
            SignedPolicy::Refuse,
            "view_refused:1:provider_constraint",
        ),
    ] {
        let dir = scratch();
        let db = open(dir.path());
        let ledger = crate::test_support::ledger(db.clone()).unwrap();
        let engine = crate::test_support::engine(db, SESSION).unwrap();
        let mut transcript = transcript();
        transcript[2].parts[0].bytes = "signed".into();
        transcript[2].completed_turn = completed;
        let v = view(
            1,
            vec![ViewRange::replace(0, 1, "[]"), ViewRange::keep(1, 3)],
        );
        engine
            .intake(&ViewReady::for_view(&v), &v, "lineage", &transcript, 2)
            .unwrap();
        let result = step(&engine, &ledger, &transcript, &Host::default(), policy);
        assert!(notice(&engine).events.iter().any(|e| e.token() == expected));
        if completed && policy != SignedPolicy::Refuse {
            let Boundary::View { plan, .. } = result else {
                panic!()
            };
            assert!(plan.edits.contains(&Edit::RemovePart {
                mid: "m2".into(),
                part: "p2".into()
            }));
        } else {
            assert_eq!(result, Boundary::Initial);
        }
        if !completed {
            transcript[2].completed_turn = true;
            assert!(matches!(
                step(&engine, &ledger, &transcript, &Host::default(), policy),
                Boundary::View { version: 1, .. }
            ));
        }
    }
}

#[test]
fn server_binding_keeps_completed_signed_bytes_across_reopen() {
    let dir = scratch();
    let db = open(dir.path());
    let ledger = crate::test_support::ledger(db.clone()).unwrap();
    let engine = crate::test_support::engine(db.clone(), SESSION).unwrap();
    let mut transcript = transcript();
    transcript[2].parts[0].bytes = "signed".into();
    let v = view(
        1,
        vec![ViewRange::replace(0, 1, "[]"), ViewRange::keep(1, 3)],
    );
    engine
        .intake(&ViewReady::for_view(&v), &v, "lineage", &transcript, 2)
        .unwrap();
    let policy = SignedPolicy::KeepCompletedDeferCurrent { at_ceiling: false };
    let first = step(&engine, &ledger, &transcript, &Host::default(), policy);
    let Boundary::View { plan, .. } = &first else {
        panic!("completed signed reasoning must not block the view")
    };
    assert_eq!(plan.edits.len(), 1);
    assert!(matches!(
        plan.edits.iter().next(),
        Some(Edit::ReplaceRange { .. })
    ));
    assert!(!notice(&engine)
        .events
        .iter()
        .any(|e| e.token().contains("strip_signed_reasoning")));
    drop(engine);
    let engine = crate::test_support::engine(db, SESSION).unwrap();
    assert_eq!(
        step(&engine, &ledger, &transcript, &Host::default(), policy),
        first
    );
    assert_eq!(transcript[2].parts[0].bytes, "signed");
}

#[test]
fn server_binding_defers_current_signed_loop_until_user_boundary() {
    let dir = scratch();
    let db = open(dir.path());
    let ledger = crate::test_support::ledger(db.clone()).unwrap();
    let engine = crate::test_support::engine(db, SESSION).unwrap();
    let mut transcript = transcript();
    transcript[2].parts[0].bytes = "signed".into();
    transcript[2].completed_turn = false;
    let v = view(
        1,
        vec![ViewRange::replace(0, 1, "[]"), ViewRange::keep(1, 3)],
    );
    engine
        .intake(&ViewReady::for_view(&v), &v, "lineage", &transcript, 2)
        .unwrap();
    let policy = SignedPolicy::KeepCompletedDeferCurrent { at_ceiling: false };
    assert_eq!(
        step(&engine, &ledger, &transcript, &Host::default(), policy),
        Boundary::Initial
    );
    assert!(notice(&engine)
        .events
        .iter()
        .any(|e| e.token() == "view_deferred:1:signed_reasoning"));
    transcript[2].completed_turn = true;
    let Boundary::View {
        version: 1, plan, ..
    } = step(&engine, &ledger, &transcript, &Host::default(), policy)
    else {
        panic!("user boundary must release the deferred view")
    };
    assert_eq!(plan.edits.len(), 1);
}

#[test]
fn server_binding_ceiling_overrides_current_signed_loop_deferral() {
    let dir = scratch();
    let db = open(dir.path());
    let ledger = crate::test_support::ledger(db.clone()).unwrap();
    let engine = crate::test_support::engine(db, SESSION).unwrap();
    let mut transcript = transcript();
    transcript[2].parts[0].bytes = "signed".into();
    transcript[2].completed_turn = false;
    let v = view(
        1,
        vec![ViewRange::replace(0, 1, "[]"), ViewRange::keep(1, 3)],
    );
    engine
        .intake(&ViewReady::for_view(&v), &v, "lineage", &transcript, 2)
        .unwrap();
    assert_eq!(
        step(
            &engine,
            &ledger,
            &transcript,
            &Host::default(),
            SignedPolicy::KeepCompletedDeferCurrent { at_ceiling: false }
        ),
        Boundary::Initial
    );
    let Boundary::View {
        version: 1, plan, ..
    } = step(
        &engine,
        &ledger,
        &transcript,
        &Host::default(),
        SignedPolicy::KeepCompletedDeferCurrent { at_ceiling: true },
    )
    else {
        panic!("ceiling must release the deferred view")
    };
    assert_eq!(plan.edits.len(), 1);
    assert!(matches!(
        plan.edits.iter().next(),
        Some(Edit::ReplaceRange { .. })
    ));
}

#[test]
fn durable_events_split_without_loss_and_marker_outcomes_follow_the_cut() {
    let dir = scratch();
    let db = open(dir.path());
    let ledger = crate::test_support::ledger(db.clone()).unwrap();
    let engine = crate::test_support::engine(db, SESSION).unwrap();
    for n in 0..40 {
        engine
            .queue_event(
                Event::ViewRefused {
                    view_version: n + 1,
                    reason: "unknown_part".into(),
                },
                false,
            )
            .unwrap();
    }
    assert!(engine.queue_event(Event::TtlExpired, false).is_err());
    let first = notice(&engine);
    assert!(first.events.len() <= 32);
    let second = notice(&engine);
    assert_eq!(first.events.len() + second.events.len(), 40);
    assert_eq!(
        super::notice::message_digest(&json!({"content":{"b":2,"a":1},"role":"user"})),
        first.through_digest
    );
    let v = view(
        1,
        vec![ViewRange::replace(0, 1, "[]"), ViewRange::keep(1, 3)],
    )
    .with_cut(ViewCut::new("cut", 0));
    engine
        .intake(&ViewReady::for_view(&v), &v, "lineage", &transcript(), 2)
        .unwrap();
    assert!(matches!(
        step(
            &engine,
            &ledger,
            &transcript(),
            &Host::default(),
            SignedPolicy::StripCompletedOrDefer
        ),
        Boundary::View {
            marker_due: Some(_),
            ..
        }
    ));
    engine
        .marker_outcome(1, "cut", MarkerOutcome::Deferred)
        .unwrap();
    assert_eq!(
        notice(&engine).events[0].token(),
        "marker_outcome:deferred:cut"
    );
    engine
        .marker_outcome(1, "cut", MarkerOutcome::Applied)
        .unwrap();
    let n = notice(&engine);
    assert_eq!(n.events[0].token(), "marker_outcome:applied:cut");
    assert_eq!(n.applied_view_version, Some(1));
    assert!(matches!(
        step(
            &engine,
            &ledger,
            &transcript(),
            &Host::default(),
            SignedPolicy::StripCompletedOrDefer
        ),
        Boundary::View {
            marker_due: None,
            ..
        }
    ));
}

#[test]
fn schema_ahead_refuses_without_changing_the_store() {
    let dir = scratch();
    let db = open(dir.path());
    let _engine = crate::test_support::engine(db.clone(), SESSION).unwrap();
    assert_eq!(NAMESPACE, "runner_compaction");
    let mut future = MIGRATIONS.to_vec();
    future.push(cortexkit_store::Migration {
        version: MIGRATIONS.last().unwrap().version + 1,
        statements: "SELECT 1;",
    });
    db.migrate(NAMESPACE, &future).unwrap();
    assert!(crate::test_support::engine(db, SESSION).is_err());
}

#[derive(Default)]
struct FakeClock(Cell<u64>);
impl Clock for FakeClock {
    fn now_ms(&self) -> u64 {
        self.0.get()
    }
    fn sleep_until(&self, deadline: u64) -> impl Future<Output = ()> {
        std::future::poll_fn(move |_| {
            if self.now_ms() >= deadline {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
    }
}
struct Timeout<'a>(&'a FakeClock);
impl RideCall for Timeout<'_> {
    fn call(&self, request: RideRequest) -> impl Future<Output = Result<RideAnswer, ()>> {
        std::future::poll_fn(move |cx| {
            self.0 .0.set(self.0.now_ms() + request.deadline_ms);
            cx.waker().wake_by_ref();
            Poll::Pending
        })
    }
}
struct Answer(Result<RideAnswer, ()>);
impl RideCall for Answer {
    fn call(&self, _: RideRequest) -> impl Future<Output = Result<RideAnswer, ()>> {
        ready(self.0.clone())
    }
}
fn run<F: Future>(future: F) -> F::Output {
    let mut cx = Context::from_waker(Waker::noop());
    let mut future = std::pin::pin!(future);
    for _ in 0..10 {
        if let Poll::Ready(value) = future.as_mut().poll(&mut cx) {
            return value;
        }
    }
    panic!("future did not finish")
}
#[test]
fn rewrite_timeout_never_ends_the_run() {
    for cause in [
        RideCause::TtlExpired,
        RideCause::ModelChange,
        RideCause::SurfaceChange,
    ] {
        let clock = FakeClock::default();
        let mut m = Machine::new(SESSION, None, Some(300_000)).unwrap();
        let Action::Ride(request) = m.rewrite(&clock, cause).unwrap() else {
            panic!()
        };
        assert_eq!(request.deadline_ms, 10_000);
        assert!(run(m.ride(&clock, &Timeout(&clock), request)).is_none());
        assert_eq!(m.poll(&clock, 50, 100, None), Action::Send);
    }
    assert!(Machine::new(SESSION, None, None)
        .unwrap()
        .rewrite(&FakeClock::default(), RideCause::TtlExpired)
        .is_err());
}
#[test]
fn without_ceiling_never_sends_over_window() {
    let clock = FakeClock::default();
    let mut m = Machine::new(SESSION, None, None).unwrap();
    assert_eq!(
        m.begin(&clock, 101, 100, false, None),
        Action::ContextCeiling {
            window: 100,
            size: 101,
            cause: "over_window"
        }
    );
    assert_eq!(m.begin(&clock, 100, 100, false, None), Action::Send);
}
#[test]
fn ceiling_waits_uses_absolute_deadline_and_chooses_terminal_causes() {
    for (size, unavailable, cause) in [
        (101, false, "over_window"),
        (95, false, "view_timeout"),
        (95, true, "provider_unavailable"),
    ] {
        let clock = FakeClock(Cell::new(1000));
        let mut m = Machine::new(SESSION, Some(CeilingPolicy::new(0.9, 300_000)), None).unwrap();
        let Action::Ride(request) = m.begin(&clock, size, 100, false, None) else {
            panic!()
        };
        assert_eq!(request.deadline_ms, 300_000);
        assert_eq!(m.waiting().unwrap().deadline_ms, 301_000);
        assert_eq!(m.waiting().unwrap().reason, "context_ceiling_wait");
        assert!(run(m.ride(
            &clock,
            &Answer(if unavailable {
                Err(())
            } else {
                Ok(RideAnswer::nothing())
            }),
            request
        ))
        .is_none());
        assert!(matches!(
            m.poll(&clock, size, 100, None),
            Action::Waiting(_)
        ));
        clock.0.set(301_000);
        assert_eq!(
            m.poll(&clock, size, 100, None),
            Action::ContextCeiling {
                window: 100,
                size,
                cause
            }
        );
    }
    let clock = FakeClock::default();
    let mut m = Machine::new(
        SESSION,
        Some(CeilingPolicy::new(0.9, 100).with_on_overflow()),
        None,
    )
    .unwrap();
    let Action::Ride(request) = m.begin(&clock, 50, 100, true, Some(1)) else {
        panic!()
    };
    let v = kept(2);
    assert_eq!(
        run(m.ride(&clock, &Answer(Ok(RideAnswer::view(v.clone()))), request)),
        Some(v)
    );
    assert!(matches!(
        m.poll(&clock, 50, 100, Some(1)),
        Action::Waiting(_)
    ));
    assert_eq!(m.poll(&clock, 50, 100, Some(2)), Action::Send);
    assert!(Machine::new(SESSION, Some(CeilingPolicy::new(0.9, 300_001)), None).is_err());
}

#[test]
fn an_applied_view_tags_new_tail_parts_without_changing_its_version() {
    let dir = scratch();
    let db = open(dir.path());
    let ledger = crate::test_support::ledger(db.clone()).unwrap();
    let engine = crate::test_support::engine(db, SESSION).unwrap();
    let v = kept(1);
    let mut transcript = transcript();
    engine
        .intake(&ViewReady::for_view(&v), &v, "lineage", &transcript, 2)
        .unwrap();
    step(
        &engine,
        &ledger,
        &transcript,
        &Host::default(),
        SignedPolicy::StripCompletedOrDefer,
    );
    transcript.push(Transcript {
        ordinal: 3,
        mid: "m3".into(),
        role: "user".into(),
        parts: vec![Part {
            key: "p3".into(),
            bytes: "text3".into(),
        }],
        completed_turn: false,
    });
    ledger
        .assign(
            SESSION,
            "lineage",
            NewPart {
                mid: "m3",
                part: 0,
                kind: &PartKind::new("text").unwrap(),
                digest: &crate::part_digest("text3"),
                content: "text3",
            },
        )
        .unwrap();
    let Boundary::View { version, plan, .. } = step(
        &engine,
        &ledger,
        &transcript,
        &Host::default(),
        SignedPolicy::StripCompletedOrDefer,
    ) else {
        panic!()
    };
    assert_eq!(version, 1);
    assert_eq!(
        plan.edits,
        vec![Edit::PrependTag {
            mid: "m3".into(),
            part: "p3".into(),
            text: "§1§ ".into()
        }]
    );
}

pub(super) fn replay_plan(
    view: &CompactionView,
    rows: &[contract::view::TranscriptMessage],
) -> Vec<serde_json::Value> {
    let dir = scratch();
    let db = open(dir.path());
    let ledger = crate::test_support::ledger(db.clone()).unwrap();
    let engine = crate::test_support::engine(db, SESSION).unwrap();
    let transcript: Vec<_> = rows
        .iter()
        .map(|m| Transcript {
            ordinal: m.ordinal,
            mid: m.mid.clone(),
            role: m.message["role"].as_str().unwrap().into(),
            parts: m
                .parts
                .iter()
                .zip(m.message["content"].as_array().unwrap())
                .map(|(key, value)| Part {
                    key: key.clone(),
                    bytes: serde_json::to_string(value).unwrap(),
                })
                .collect(),
            completed_turn: true,
        })
        .collect();
    assert_eq!(
        engine
            .intake(
                &ViewReady::for_view(view),
                view,
                &view.lineage_id,
                &transcript,
                0
            )
            .unwrap(),
        ViewDisposition::Apply
    );
    let Boundary::View { plan, .. } = engine
        .step(Step {
            lineage: &view.lineage_id,
            transcript: &transcript,
            ledger: &ledger,
            render_tags: false,
            provider: "test",
            render_assistant_text_tags: false,
            harness: &Host::default(),
            signed_policy: SignedPolicy::Refuse,
            revert_below: 0,
        })
        .unwrap()
    else {
        panic!()
    };
    let mut edited = rows.to_vec();
    for row in &mut edited {
        let mut parts = Vec::new();
        for (key, part) in row
            .parts
            .iter()
            .zip(row.message["content"].as_array().unwrap())
        {
            let mut part = Some(part.clone());
            for e in &plan.edits {
                match e {
                    Edit::RemovePart { mid, part: key2 } if mid == &row.mid && key == key2 => {
                        part = None
                    }
                    Edit::ReplacePart {
                        mid,
                        part: key2,
                        bytes,
                    } if mid == &row.mid && key == key2 => {
                        part = Some(serde_json::from_str(bytes).unwrap())
                    }
                    _ => {}
                }
            }
            if let Some(part) = part {
                parts.push(part);
            }
        }
        row.message["content"] = serde_json::Value::Array(parts);
    }
    let mut out = Vec::new();
    let mut cursor = 0;
    for edit in &plan.edits {
        if let Edit::ReplaceRange { from, to, bytes } = edit {
            out.extend(
                edited
                    .iter()
                    .filter(|m| m.ordinal >= cursor && m.ordinal < *from)
                    .map(|m| m.message.clone()),
            );
            out.extend(serde_json::from_str::<Vec<serde_json::Value>>(bytes).unwrap());
            cursor = *to;
        }
    }
    out.extend(
        edited
            .iter()
            .filter(|m| m.ordinal >= cursor)
            .map(|m| m.message.clone()),
    );
    out
}

#[test]
fn assistant_tags_are_provider_specific_and_frozen_at_first_render() {
    let dir = scratch();
    let db = open(dir.path());
    let ledger = crate::test_support::ledger(db.clone()).unwrap();
    let engine = crate::test_support::engine(db.clone(), SESSION).unwrap();
    let mut transcript = transcript();
    transcript[1].role = "assistant".into();
    transcript[1].parts.extend([
        Part {
            key: "thinking".into(),
            bytes: "thinking".into(),
        },
        Part {
            key: "args".into(),
            bytes: "{\"prompt\":\"arguments\"}".into(),
        },
    ]);
    for entry in &transcript {
        for (index, part) in entry.parts.iter().enumerate() {
            ledger
                .assign(
                    SESSION,
                    "lineage",
                    NewPart {
                        mid: &entry.mid,
                        part: index as u32,
                        kind: &PartKind::new("text").unwrap(),
                        digest: &crate::part_digest(&part.bytes),
                        content: &part.bytes,
                    },
                )
                .unwrap();
        }
    }
    let v = kept(1);
    engine
        .intake(&ViewReady::for_view(&v), &v, "lineage", &transcript, 2)
        .unwrap();
    let call = |provider, allowed| {
        engine
            .step(Step {
                lineage: "lineage",
                transcript: &transcript,
                ledger: &ledger,
                render_tags: true,
                provider,
                render_assistant_text_tags: allowed,
                harness: &Host::default(),
                signed_policy: SignedPolicy::StripCompletedOrDefer,
                revert_below: 2,
            })
            .unwrap()
    };
    let tags = |boundary: Boundary| {
        let Boundary::View { plan, .. } = boundary else {
            panic!()
        };
        plan.edits
            .into_iter()
            .filter_map(|e| {
                if let Edit::PrependTag { mid, part, .. } = e {
                    Some((mid, part))
                } else {
                    None
                }
            })
            .collect::<Vec<_>>()
    };
    let anthropic = tags(call("anthropic", true));
    assert_eq!(
        anthropic,
        vec![
            ("m0".into(), "p0".into()),
            ("m1".into(), "p1".into()),
            ("m2".into(), "p2".into())
        ]
    );
    assert_eq!(
        tags(call("anthropic", false)),
        anthropic,
        "same-provider flag changes must not rewrite the prefix"
    );
    let openai = tags(call("openai", false));
    assert_eq!(
        openai,
        vec![("m0".into(), "p0".into()), ("m2".into(), "p2".into())]
    );
    assert_eq!(
        tags(call("openai", true)),
        openai,
        "an untagged assistant stays untagged on the same provider"
    );
    assert_eq!(
        tags(call("anthropic", true)),
        anthropic,
        "a provider change permits a fresh decision"
    );
    assert_eq!(
        ledger.message_rows(SESSION, "m1").unwrap().len(),
        3,
        "ineligible parts still carry metadata tags"
    );
}

#[test]
fn descent_is_emitted_only_on_the_lineages_first_durable_notice() {
    use super::notice::{Descent, ReadEntry};
    let dir = scratch();
    let db = open(dir.path());
    let engine = crate::test_support::engine(db.clone(), SESSION).unwrap();
    let old = vec![
        ReadEntry {
            ordinal: 0,
            message: json!({"role":"user","content":"same"}),
        },
        ReadEntry {
            ordinal: 1,
            message: json!({"role":"assistant","content":"old"}),
        },
    ];
    let new = vec![
        ReadEntry {
            ordinal: 0,
            message: json!({"content":"same","role":"user"}),
        },
        ReadEntry {
            ordinal: 1,
            message: json!({"role":"assistant","content":"new"}),
        },
    ];
    let input = || NoticeInput {
        lineage: "new",
        descent: Some(Descent {
            lineage_id: "old:branch",
            old: &old,
            new: &new,
        }),
        through_ordinal: 1,
        message: &new[1].message,
        est_tokens: 10,
        model: "m",
        window: None,
        last_usage: None,
    };
    let first = engine.record_notice(input()).unwrap();
    assert_eq!(first.lineage_id, "new");
    let hint = first.descends_from.as_ref().unwrap();
    assert_eq!(hint.through_ordinal, 0);
    assert_eq!(
        first.to_headers()["descends_from"],
        format!(
            "old:branch:0:{}",
            super::notice::message_digest(&old[0].message)
        )
    );
    assert_eq!(first.message_id(), format!("{SESSION}:advanced:1"));
    drop(engine);
    drop(db);
    let db = open(dir.path());
    let engine = crate::test_support::engine(db, SESSION).unwrap();
    assert_eq!(engine.unpublished().unwrap()[0], first);
    let second = engine.record_notice(input()).unwrap();
    assert_eq!(second.descends_from, None);
    assert_eq!(second.seq, 2);
}

#[test]
fn initial_render_freezes_assistant_choices_before_the_first_view() {
    let dir = scratch();
    let db = open(dir.path());
    let ledger = crate::test_support::ledger(db.clone()).unwrap();
    let engine = crate::test_support::engine(db, SESSION).unwrap();
    let mut transcript = transcript();
    transcript[1].role = "assistant".into();
    ledger
        .assign(
            SESSION,
            "lineage",
            NewPart {
                mid: "m1",
                part: 0,
                kind: &PartKind::new("text").unwrap(),
                digest: &crate::part_digest("text1"),
                content: "text1",
            },
        )
        .unwrap();
    let host = Host::default();
    let input = |allowed| Step {
        lineage: "lineage",
        transcript: &transcript,
        ledger: &ledger,
        render_tags: true,
        provider: "anthropic",
        render_assistant_text_tags: allowed,
        harness: &host,
        signed_policy: SignedPolicy::StripCompletedOrDefer,
        revert_below: 2,
    };
    assert_eq!(
        engine
            .prepare_initial(input(false), Plan::default())
            .unwrap(),
        Plan::default()
    );
    let v = kept(1);
    engine
        .intake(&ViewReady::for_view(&v), &v, "lineage", &transcript, 2)
        .unwrap();
    let Boundary::View { plan, .. } = engine.step(input(true)).unwrap() else {
        panic!()
    };
    assert_eq!(
        plan,
        Plan::default(),
        "first render choices survive the transition from initial to async view"
    );
    assert!(engine
        .prepare_initial(input(true), Plan::default())
        .is_err());
}

#[test]
fn marker_notice_is_recorded_before_discard_removes_its_acknowledgement() {
    let dir = scratch();
    let db = open(dir.path());
    let ledger = crate::test_support::ledger(db.clone()).unwrap();
    let engine = crate::test_support::engine(db, SESSION).unwrap();
    let v = view(
        1,
        vec![ViewRange::replace(0, 1, "[]"), ViewRange::keep(1, 3)],
    )
    .with_cut(ViewCut::new("cut", 0));
    let transcript = transcript();
    engine
        .intake(&ViewReady::for_view(&v), &v, "lineage", &transcript, 2)
        .unwrap();
    step(
        &engine,
        &ledger,
        &transcript,
        &Host::default(),
        SignedPolicy::StripCompletedOrDefer,
    );
    engine
        .marker_outcome(1, "cut", MarkerOutcome::Applied)
        .unwrap();
    let host = Host::default();
    let input = || Step {
        lineage: "lineage",
        transcript: &transcript[..2],
        ledger: &ledger,
        render_tags: true,
        provider: "test",
        render_assistant_text_tags: false,
        harness: &host,
        signed_policy: SignedPolicy::StripCompletedOrDefer,
        revert_below: 2,
    };
    assert!(engine.step(input()).is_err());
    let marker = notice(&engine);
    assert_eq!(marker.applied_view_version, Some(1));
    assert_eq!(marker.events[0].token(), "marker_outcome:applied:cut");
    assert_eq!(engine.step(input()).unwrap(), Boundary::Initial);
    let discarded = notice(&engine);
    assert_eq!(discarded.applied_view_version, None);
    assert_eq!(discarded.events[1].token(), "view_discarded:1");
}

#[test]
fn initial_boundaries_do_not_read_tags_until_render_and_provider_changes_rebuild() {
    let dir = scratch();
    let db = open(dir.path());
    let ledger = crate::test_support::ledger(db.clone()).unwrap();
    let engine = crate::test_support::engine(db, SESSION).unwrap();
    let mut transcript = transcript();
    transcript[1].role = "assistant".into();
    for entry in &transcript {
        ledger
            .assign(
                SESSION,
                "lineage",
                NewPart {
                    mid: &entry.mid,
                    part: 0,
                    kind: &PartKind::new("text").unwrap(),
                    digest: &crate::part_digest(&entry.parts[0].bytes),
                    content: &entry.parts[0].bytes,
                },
            )
            .unwrap();
    }
    let host = Host::default();
    let input = |provider, allowed| Step {
        lineage: "lineage",
        transcript: &transcript,
        ledger: &ledger,
        render_tags: true,
        provider,
        render_assistant_text_tags: allowed,
        harness: &host,
        signed_policy: SignedPolicy::StripCompletedOrDefer,
        revert_below: 2,
    };
    assert_eq!(
        engine.step(input("anthropic", true)).unwrap(),
        Boundary::Initial
    );
    assert_eq!(ledger.take_read_queries(), 0);
    let anthropic = engine
        .prepare_initial(input("anthropic", true), Plan::default())
        .unwrap();
    assert_eq!(anthropic.edits.len(), 3);
    assert_eq!(ledger.take_read_queries(), 1);
    assert_eq!(
        engine.step(input("openai", false)).unwrap(),
        Boundary::Initial
    );
    assert_eq!(ledger.take_read_queries(), 0);
    let openai = engine
        .prepare_initial(input("openai", false), Plan::default())
        .unwrap();
    assert_eq!(openai.edits.len(), 2);
    assert_eq!(ledger.take_read_queries(), 1);
    assert_eq!(
        engine.step(input("openai", false)).unwrap(),
        Boundary::Initial
    );
    assert_eq!(ledger.take_read_queries(), 0);
    assert_eq!(
        engine
            .prepare_initial(input("openai", false), Plan::default())
            .unwrap(),
        openai
    );
    assert_eq!(ledger.take_read_queries(), 0);
}

#[path = "tests_readiness.rs"]
mod readiness;

#[path = "tests_notices.rs"]
mod notices;

#[path = "tests_source.rs"]
mod source_reads;
