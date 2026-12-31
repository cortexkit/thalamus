use crate::sqlite_integer::read_u64;
use std::collections::VecDeque;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Mutex,
};
use std::time::Duration;

use async_trait::async_trait;
use cortexkit_compaction_view::render::PlanItem;
use std::sync::Arc;

use cortexkit_role_compaction::read::Entry;
use cortexkit_role_compaction::setup::ModelRef;
use cortexkit_role_compaction::view::{Edit, EditOp, View};
use serde_json::{json, Value};

use super::{Compaction, Facts};
use crate::neutral::provider::{CallError, Route};
use crate::neutral::rides::Before;
use crate::neutral::store::CompactionStore;
use crate::neutral::{number, opencode2, Known};

mod omitted_parts;
mod sealed_history;

/// A route that answers each method from its own queue, repeating the last answer, and
/// records every call in order.
#[derive(Default)]
struct Provider {
    answers: Mutex<Vec<(&'static str, VecDeque<Value>)>>,
    calls: Mutex<Vec<Value>>,
    notes_tokens: bool,
    sealed_history: bool,
    notice_pending: AtomicBool,
    media_declaration: Mutex<Option<Result<bool, String>>>,
}

impl Provider {
    fn answer(self, method: &'static str, answers: Vec<Value>) -> Self {
        self.answers.lock().unwrap().push((method, answers.into()));
        self
    }
    fn calls(&self, method: &str) -> Vec<Value> {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| call["method"] == method)
            .map(|call| call["params"].clone())
            .collect()
    }
}

#[async_trait]
impl Route for Provider {
    async fn notices_before_ride(&self) -> bool {
        if self.notice_pending.load(Ordering::Relaxed) {
            std::future::pending().await
        } else {
            true
        }
    }

    async fn provides(&self, capability: &str) -> Result<bool, String> {
        use cortexkit_role_compaction as role;
        if capability == role::COMPACTION_MEDIA_LIMITS_PROVIDES {
            return self
                .media_declaration
                .lock()
                .unwrap()
                .clone()
                .unwrap_or(Ok(false));
        }
        Ok(match capability {
            role::COMPACTION_NOTES_TOKENS_PROVIDES => self.notes_tokens,
            role::COMPACTION_SEALED_HISTORY_PROVIDES => self.sealed_history,
            _ => false,
        })
    }

    async fn call(&self, body: Vec<u8>, _: Duration) -> Result<Vec<u8>, CallError> {
        let call: Value = serde_json::from_slice(&body).unwrap();
        self.calls.lock().unwrap().push(call.clone());
        let mut answers = self.answers.lock().unwrap();
        let Some((_, queue)) = answers.iter_mut().find(|(m, _)| *m == call["method"]) else {
            return Err(CallError::Failed("no answer".into()));
        };
        let answer = if queue.len() > 1 {
            queue.pop_front().unwrap()
        } else {
            queue.front().cloned().unwrap()
        };
        Ok(serde_json::to_vec(&answer).unwrap())
    }
}

fn entries() -> Vec<Entry> {
    let messages = vec![
        json!({"id": "u1", "type": "user", "time": {"created": 1}, "text": "hello"}),
        json!({"id": "a1", "type": "assistant", "time": {"created": 2},
               "content": [{"type": "text", "text": "hi"}]}),
        json!({"id": "u2", "type": "user", "time": {"created": 3}, "text": "again"}),
    ];
    let mut entries = opencode2::entries(&messages, 1, &Known::default()).unwrap();
    number(0, &mut entries);
    entries
}

fn opus() -> ModelRef {
    ModelRef::new("anthropic", "claude-opus-5-5")
}

fn facts() -> Facts {
    Facts {
        harness: crate::runner::host::OPENCODE2.into(),
        child_sessions_available: true,
        provider: "magic-context".into(),
        preset: "head".into(),
        model: opus(),
        preserved_reasoning: None,
        media: None,
        context_window: 200_000,
        output_reserve: 32_000,
        surface: None,
        notes_tokens: Some(0),
        fills: Default::default(),
        detects_cache_expiry: false,
        detects_account_change: false,
        child_harness: None,
        host_can_compact: false,
        requests_follow_setup: false,
        signed_floor: None,
        reported_floor: None,
        unknown_through: None,
        signs_after: None,
    }
}

/// A host knows a part by its number only, so the message number up to which replies lose their
/// section signs becomes the last part number of that very message.
#[test]
fn the_signs_begin_after_the_last_part_of_the_last_earlier_message() {
    let entries = entries();
    let above = |signs_after| {
        let facts = Facts {
            signs_after,
            ..facts()
        };
        facts.signs_above(&entries)
    };
    let tags: Vec<_> = entries.iter().map(|entry| entry.parts[0].tag).collect();
    assert_eq!(tags, [Some(1), Some(2), Some(3)]);
    assert_eq!(above(Some(2)), Some(2));
    assert_eq!(above(Some(9)), Some(3));
    // A new chat keeps them in every reply; an old one in none.
    assert_eq!(above(Some(0)), Some(0));
    assert_eq!(above(None), None);
}

/// A warm request that fits: no ride.
fn warm(model: &ModelRef) -> Before<'_> {
    Before {
        now_ms: 600_000,
        cache_expired: false,
        model,
        previous_model: Some(model),
        thinking_modes: None,
        effort_change_cache: None,
        surface: "s",
        previous_surface: Some("s"),
        account_changed: false,
        request_tokens: 1_000,
        usable_tokens: 168_000,
        refused: None,
        replanned: false,
    }
}

fn drop_first_question(version: u64) -> View {
    View::seal(
        version,
        vec![Edit::new(
            version,
            EditOp::Drop {
                mid: "u1".into(),
                part: None,
            },
        )],
    )
}

fn compaction() -> (tempfile::TempDir, Compaction) {
    let dir = tempfile::tempdir().unwrap();
    let (store, _ledger) = crate::tests::open(&dir.path().join("store.db"));
    (dir, Compaction::new(CompactionStore::open(store).unwrap()))
}

#[tokio::test]
async fn an_empty_import_plan_starts_at_its_floor() {
    let (_dir, compaction) = compaction();
    let mut stored = super::Stored::default();
    std::sync::Arc::make_mut(&mut stored.views).import_tag_floor = Some(90);
    compaction.store.put("s1", &stored).unwrap();
    let plan = compaction
        .next_plan("s1", &facts(), &[], None)
        .await
        .unwrap();
    assert!(plan.items.is_empty());
    assert_eq!(plan.last_tag, 90);
}

/// [`compaction`] over a store that counts each row written to the views' table and to
/// the progress table ([`writes`]).
fn counted() -> (
    tempfile::TempDir,
    std::sync::Arc<cortexkit_store::SqliteStore>,
    Compaction,
) {
    let dir = tempfile::tempdir().unwrap();
    let (store, _ledger) = crate::tests::open(&dir.path().join("store.db"));
    let compaction = Compaction::new(CompactionStore::open(store.clone()).unwrap());
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "CREATE TABLE written(part TEXT NOT NULL);
                 CREATE TRIGGER views_added AFTER INSERT ON runner_compaction_session
                 BEGIN INSERT INTO written VALUES('views'); END;
                 CREATE TRIGGER views_changed AFTER UPDATE ON runner_compaction_session
                 BEGIN INSERT INTO written VALUES('views'); END;
                 CREATE TRIGGER state_added AFTER INSERT ON runner_compaction_progress
                 BEGIN INSERT INTO written VALUES('state'); END;
                 CREATE TRIGGER state_changed AFTER UPDATE ON runner_compaction_progress
                 BEGIN INSERT INTO written VALUES('state'); END;",
            )
        })
        .unwrap();
    (dir, store, compaction)
}

#[tokio::test]
async fn notice_passes_parse_views_once_and_see_an_applied_view() {
    let (_dir, store, initial) = counted();
    let mut stored = super::Stored::default();
    stored.setup.ready = true;
    initial.store.put("s1", &stored).unwrap();
    drop(initial);
    let compaction = Compaction::new(CompactionStore::open(store.clone()).unwrap());
    compaction.count_set_up_for_test("s1");
    writes(&store);
    let provider =
        Provider::default().answer("compaction.notice", vec![json!({"answer": "received"})]);
    let entries = entries();
    for _ in 0..8 {
        compaction
            .wrote("s1", &facts(), &provider, &entries, None, 100)
            .await
            .unwrap();
    }
    assert_eq!(compaction.store.parse_count(), 1);
    assert_eq!(
        provider.calls("compaction.notice").len(),
        1,
        "redundant notices stay suppressed"
    );
    assert_eq!(writes(&store).0, 0, "notices must not rewrite views");

    hand_over(&compaction, drop_first_question(1), &entries).await;
    let before_step = writes(&store).0;
    assert_eq!(before_step, 1, "accepting a view persists it");
    let model = opus();
    compaction
        .before_step("s1", &facts(), &provider, &warm(&model), &entries, None)
        .await
        .unwrap();
    assert_eq!(writes(&store).0, 1, "applying a pending view persists it");
    compaction
        .wrote("s1", &facts(), &provider, &entries, None, 101)
        .await
        .unwrap();
    assert_eq!(
        compaction.store.parse_count(),
        1,
        "committed views enter the cache directly"
    );
    assert_eq!(
        newest(&provider, "compaction.notice")["applied_view"]["version"],
        1
    );
    let disk = CompactionStore::open(store).unwrap().load("s1").unwrap();
    assert_eq!(disk.views.applied.as_ref().unwrap().version, 1);
}

#[tokio::test]
async fn a_changed_rebase_is_saved_but_an_identical_rebase_writes_nothing() {
    let (_dir, store, compaction) = counted();
    let entries = entries();
    let mut stored = super::Stored::default();
    stored.setup.ready = true;
    Arc::make_mut(&mut stored.views).applied = Some(cutting(1, "a1"));
    compaction.store.put("s1", &stored).unwrap();
    writes(&store);
    let provider = Provider::default();
    let model = opus();
    for expected_writes in [1, 0] {
        compaction
            .before_step("s1", &facts(), &provider, &warm(&model), &entries, None)
            .await
            .unwrap();
        assert_eq!(writes(&store).0, expected_writes);
        let disk = CompactionStore::open(store.clone())
            .unwrap()
            .load("s1")
            .unwrap();
        let base = disk.views.base.as_ref().unwrap();
        assert_eq!(
            (&*base.through, base.ordinal, base.checkpoint),
            ("a1", 2, 2)
        );
    }
}

/// A synthetic large view for repeatable Linux release measurements, without a live
/// store. Times only this module's notice pass over stored views, including a suppressed
/// redundant notice. It leaves out the runner's work before the pass: turning the host's
/// stored messages into compaction entries, and looking up which view each reply was
/// generated under.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn large_views_notice_pass_cpu() {
    fn cpu_ticks() -> u64 {
        let stat = std::fs::read_to_string("/proc/self/stat").unwrap();
        let fields: Vec<_> = stat
            .rsplit_once(')')
            .unwrap()
            .1
            .split_whitespace()
            .collect();
        fields[11].parse::<u64>().unwrap() + fields[12].parse::<u64>().unwrap()
    }
    let (_dir, compaction) = compaction();
    let mut edits: Vec<_> = (0..12_000)
        .map(|i| {
            Edit::new(
                i + 1,
                EditOp::Drop {
                    mid: format!("message_{i:032}"),
                    part: None,
                },
            )
        })
        .collect();
    let initial_bytes = serde_json::to_vec(&View::seal(1, edits.clone()))
        .unwrap()
        .len();
    edits.truncate(edits.len() * 819_200 / initial_bytes);
    let views = crate::neutral::views::Views {
        applied: Some(View::seal(1, edits)),
        ..Default::default()
    };
    let bytes = serde_json::to_vec(&views).unwrap().len();
    assert!((800_000..840_000).contains(&bytes), "{bytes}");
    let mut stored = super::Stored::default();
    stored.setup.ready = true;
    stored.views = views.into();
    compaction.store.put("s1", &stored).unwrap();
    compaction.count_set_up_for_test("s1");
    let provider =
        Provider::default().answer("compaction.notice", vec![json!({"answer": "received"})]);
    let entries = entries();
    let facts = facts();
    let passes = std::env::var("THALAMUS_NOTICE_BENCH_PASSES")
        .map(|s| s.parse().unwrap())
        .unwrap_or(16);
    // Warm the outbox and any token counts before the timed redundant passes.
    compaction
        .wrote("s1", &facts, &provider, &entries, None, 100)
        .await
        .unwrap();
    let ticks_per_second: f64 = String::from_utf8(
        std::process::Command::new("getconf")
            .arg("CLK_TCK")
            .output()
            .unwrap()
            .stdout,
    )
    .unwrap()
    .trim()
    .parse()
    .unwrap();
    let start = cpu_ticks();
    for _ in 0..passes {
        assert!(compaction.owe_notice("s1").await.unwrap());
        compaction.generated_under("s1", &[]).await.unwrap();
        compaction
            .next_plan("s1", &facts, &entries, None)
            .await
            .unwrap();
        compaction
            .marker_due(
                "s1",
                &[],
                &[],
                &entries,
                None,
                100,
                || "marker".into(),
                |_, _| None,
            )
            .await
            .unwrap();
        compaction
            .wrote("s1", &facts, &provider, &entries, None, 100)
            .await
            .unwrap();
    }
    let cpu_ms = (cpu_ticks() - start) as f64 * 1000.0 / ticks_per_second;
    assert_eq!(provider.calls("compaction.notice").len(), 1);
    println!("notice_cpu views_bytes={bytes} entries={} passes={passes} cpu_ms={cpu_ms:.3} cpu_ms_per_pass={:.6}", entries.len(), cpu_ms / f64::from(passes));
}

/// How many times the views' row and the progress row were written since the last call.
fn writes(store: &cortexkit_store::SqliteStore) -> (u64, u64) {
    store
        .with_conn(|conn| {
            let counts = conn.query_row(
                "SELECT COUNT(*) FILTER (WHERE part='views'), COUNT(*) FILTER (WHERE part='state') \
                 FROM written",
                [],
                |row| Ok((read_u64(row, 0)?, read_u64(row, 1)?)),
            )?;
            conn.execute("DELETE FROM written", [])?;
            Ok(counts)
        })
        .unwrap()
}

fn mids(plan: &super::StepPlan) -> Vec<String> {
    plan.plan
        .items
        .iter()
        .filter_map(|item| match item {
            PlanItem::Entry { mid, .. } => Some(mid.clone()),
            _ => None,
        })
        .collect()
}

/// The texts of the sends a step's plan puts after tool results, in order.
fn rides(plan: &super::StepPlan) -> Vec<String> {
    plan.plan
        .items
        .iter()
        .flat_map(|item| match item {
            PlanItem::Entry { parts, .. } => parts.clone(),
            _ => Vec::new(),
        })
        .flat_map(|part| part.rides)
        .filter_map(|ride| ride.delivered.text.map(|text| text.to_string()))
        .collect()
}

/// A question and a reply whose tool call `read` carried a send, as Pi stores them.
fn ridden_entries() -> Vec<Entry> {
    let at = |second: u32| format!("2026-11-02T11:00:{second:02}.000Z");
    let rows = vec![
        json!({"type": "message", "id": "u1", "parentId": null, "timestamp": at(0),
               "message": {"role": "user", "content": "look", "timestamp": 0}}),
        json!({"type": "message", "id": "a1", "parentId": "u1", "timestamp": at(1),
               "message": {"role": "assistant", "stopReason": "toolUse",
                           "content": [{"type": "toolCall", "id": "read", "name": "read", "arguments": {}}]}}),
        json!({"type": "message", "id": "r1", "parentId": "a1", "timestamp": at(2),
               "message": {"role": "toolResult", "toolCallId": "read", "toolName": "read",
                           "isError": false, "content": [{"type": "text", "text": "file text"}]}}),
    ];
    let mut known = Known::default();
    known.delivered.insert(
        "read".into(),
        vec![cortexkit_role_compaction::part::Delivered::new(
            "notifier", "reminder",
        )],
    );
    let mut entries = crate::neutral::pi::entries(&rows, 1, &known).unwrap();
    number(0, &mut entries);
    entries
}

/// A view replacing the output of the tool call `read` carried a send on.
fn replace_read_output(version: u64, entries: &[Entry]) -> View {
    let digest = entries
        .iter()
        .flat_map(|entry| &entry.parts)
        .find(|part| part.id == "read")
        .unwrap()
        .digest
        .clone();
    View::seal(
        version,
        vec![Edit::new(
            1,
            EditOp::Replace {
                mid: "a1".into(),
                part: "read".into(),
                field: "output".into(),
                value: json!("[dropped]"),
                expect: digest,
            },
        )],
    )
}

/// Each round trip to the provider logs one line with the session and how long the
/// provider took: a ride (`compaction.ride`, asking the provider for a fresh view before a
/// step that wouldn't fit), and a notice of a write, each saying whether it was answered.
#[tokio::test]
async fn each_ride_and_notice_round_trip_logs_one_line() {
    let (lines, _guard) = crate::logging::tests::Lines::of(&[
        "compaction notice round trip",
        "compaction ride round trip",
    ]);
    let (_dir, compaction) = compaction();
    let provider = Provider::default()
        .answer("compaction.setup", vec![json!({"answer": "ready"})])
        .answer("compaction.ride", vec![json!({"answer": "nothing"})])
        .answer("compaction.notice", vec![json!({"answer": "received"})]);
    let model = opus();
    // A new surface rides, and the request still goes out when the ride brings no view.
    let mut before = warm(&model);
    before.previous_surface = Some("older");
    compaction
        .before_step("s1", &facts(), &provider, &before, &entries(), None)
        .await
        .unwrap();
    compaction
        .wrote("s1", &facts(), &provider, &entries(), None, 600_100)
        .await
        .unwrap();
    assert_eq!(provider.calls("compaction.ride").len(), 1);
    assert_eq!(provider.calls("compaction.notice").len(), 1);
    let logged = lines.taken();
    let messages: Vec<&str> = logged.iter().map(|line| line.message.as_str()).collect();
    assert_eq!(
        messages,
        ["compaction ride round trip", "compaction notice round trip"]
    );
    for line in &logged {
        assert_eq!(line.target, "compaction");
        assert_eq!(line.fields["session"], "s1");
        assert!(line.fields["elapsed_ms"].parse::<u64>().is_ok(), "{line:?}");
    }
    assert_eq!(logged[0].fields["with_view"], "false");
    assert_eq!(logged[1].fields["answered"], "true");
}

/// A view a build before plan versions were recorded applied keeps rendering its rides as
/// that build rendered them, at plan version 2: the send riding a result it replaced
/// still follows it, so the request's bytes and the prompt cache holding them stay. The
/// provider's next view applies at the library's own version, where a replaced result
/// takes its rides with it.
#[tokio::test]
async fn a_view_applied_before_plan_versions_were_recorded_keeps_its_rides_until_the_next_view() {
    let (_dir, compaction) = compaction();
    let provider = Provider::default().answer("compaction.setup", vec![json!({"answer": "ready"})]);
    let model = opus();
    let entries = ridden_entries();
    let first = replace_read_output(1, &entries);
    // What such a build stored: the applied view, and no plan version.
    let mut older = super::Stored::default();
    Arc::make_mut(&mut older.views).applied = Some(first.clone());
    compaction.store.put("s1", &older).unwrap();

    let plan = compaction
        .before_step("s1", &facts(), &provider, &warm(&model), &entries, None)
        .await
        .unwrap();
    assert_eq!(plan.view_version, Some(1));
    assert_eq!(
        rides(&plan),
        ["reminder"],
        "the ride still follows the replaced result"
    );

    let next = View::seal(2, first.edits.clone());
    compaction
        .serve(
            "s1",
            &facts(),
            "magic-context",
            "session.apply_view",
            json!({"view": next}),
            &entries,
            None,
        )
        .await
        .unwrap()
        .unwrap();
    let plan = compaction
        .before_step("s1", &facts(), &provider, &warm(&model), &entries, None)
        .await
        .unwrap();
    assert_eq!(plan.view_version, Some(2));
    assert_eq!(
        rides(&plan),
        Vec::<String>::new(),
        "the next view's replaced result goes out alone"
    );

    // A session with no view renders every ride after its result, as before.
    let plan = compaction
        .before_step("s2", &facts(), &provider, &warm(&model), &entries, None)
        .await
        .unwrap();
    assert_eq!(plan.view_version, None);
    assert_eq!(rides(&plan), ["reminder"]);
}

/// A send's `part_tag` slot renders the number the next request shows for the part: a
/// view handed over and not yet applied counts, so a part it drops shows no number, and
/// nothing stored changes.
#[tokio::test]
async fn the_next_request_shows_the_numbers_of_the_parts_its_view_keeps() {
    let (_dir, compaction) = compaction();
    let all = compaction
        .next_shown("s1", &facts(), &entries(), None)
        .await
        .unwrap();
    assert_eq!(all.get(&("u1".into(), "text".into())), Some(&1));
    assert_eq!(all.get(&("u2".into(), "text".into())), Some(&3));
    compaction
        .serve(
            "s1",
            &facts(),
            "magic-context",
            "session.apply_view",
            json!({"view": drop_first_question(3)}),
            &entries(),
            None,
        )
        .await
        .unwrap()
        .unwrap();
    let kept = compaction
        .next_shown("s1", &facts(), &entries(), None)
        .await
        .unwrap();
    assert_eq!(
        kept.get(&("u1".into(), "text".into())),
        None,
        "the view drops it"
    );
    assert_eq!(kept.get(&("a1".into(), "0".into())), Some(&2));
    assert_eq!(kept.get(&("u2".into(), "text".into())), Some(&3));
    assert!(
        compaction.load("s1").unwrap().views.pending.is_some(),
        "working out the numbers applies nothing"
    );
}

/// Compaction contract S7: a view that the provider hands over while Setup is open is
/// promised for the next request only before the chat's first reply.
#[tokio::test]
async fn setup_promises_a_view_for_the_first_request_only_before_the_first_reply() {
    for (messages, promised) in [(1, json!(true)), (3, Value::Null)] {
        let (_dir, compaction) = compaction();
        let provider =
            Provider::default().answer("compaction.setup", vec![json!({"answer": "ready"})]);
        let entries = &entries()[..messages];
        compaction
            .before_step("s1", &facts(), &provider, &warm(&opus()), entries, None)
            .await
            .unwrap();
        let setup = &provider.calls("compaction.setup")[0];
        assert_eq!(setup["view_in_setup"], promised, "{messages}: {setup}");
    }
}

#[tokio::test]
async fn setup_comes_before_the_first_step_and_a_write_then_sends_its_notice() {
    let (_dir, compaction) = compaction();
    let provider = Provider::default()
        .answer("compaction.setup", vec![json!({"answer": "ready"})])
        .answer("compaction.notice", vec![json!({"answer": "received"})]);
    let model = opus();
    let plan = compaction
        .before_step("s1", &facts(), &provider, &warm(&model), &entries(), None)
        .await
        .unwrap();
    assert_eq!(provider.calls("compaction.setup").len(), 1);
    assert_eq!(provider.calls("compaction.setup")[0]["preset"], "head");
    assert!(
        provider.calls("compaction.ride").is_empty(),
        "a warm request that fits doesn't ride"
    );
    assert_eq!(plan.view_version, None);
    assert_eq!(mids(&plan), ["u1", "a1", "u2"]);

    compaction
        .wrote("s1", &facts(), &provider, &entries(), None, 600_100)
        .await
        .unwrap();
    let notices = provider.calls("compaction.notice");
    assert_eq!(notices.len(), 1);
    assert_eq!(notices[0]["seq"], 1);
    assert!(
        notices[0]["conditions"].get("last_prompt_tokens").is_none(),
        "no request has reported a prompt yet: {}",
        notices[0]
    );
    assert_eq!(notices[0]["newest"]["mid"], "u2");
    // Setup named `u2` and nothing was written since: the provider reads the entries
    // itself, and the notice brings the runner's conditions with none of them.
    assert!(
        notices[0]["entries"].as_array().is_none_or(Vec::is_empty),
        "the first notice after Setup replayed entries: {}",
        notices[0]
    );
}

#[tokio::test]
async fn redundant_writes_settle_the_owed_notice_but_conditions_only_changes_send() {
    let (_dir, compaction) = compaction();
    let provider = Provider {
        notes_tokens: true,
        ..Provider::default()
    }
    .answer("compaction.setup", vec![json!({"answer": "ready"})])
    .answer("compaction.notice", vec![json!({"answer": "received"})]);
    compaction
        .before_step("s1", &facts(), &provider, &warm(&opus()), &entries(), None)
        .await
        .unwrap();
    for _ in 0..3 {
        assert!(compaction.owe_notice("s1").await.unwrap());
        compaction
            .wrote("s1", &facts(), &provider, &entries(), None, 600_100)
            .await
            .unwrap();
        assert!(!compaction.load("s1").unwrap().outbox.dirty);
    }
    assert_eq!(provider.calls("compaction.notice").len(), 1);
    let mut changed = facts();
    changed.notes_tokens = Some(42);
    compaction
        .wrote("s1", &changed, &provider, &entries(), None, 600_200)
        .await
        .unwrap();
    let notices = provider.calls("compaction.notice");
    assert_eq!(notices.len(), 2);
    assert!(notices[1]["entries"].as_array().is_none_or(Vec::is_empty));
    assert_eq!(notices[1]["conditions"]["notes_tokens"]["count"], 42);
}

#[tokio::test]
async fn a_view_a_ride_brings_back_applies_to_the_same_step() {
    let (_dir, compaction) = compaction();
    let provider = Provider::default()
        .answer("compaction.setup", vec![json!({"answer": "ready"})])
        .answer(
            "compaction.ride",
            vec![json!({"answer": "view", "view": drop_first_question(2)})],
        );
    let model = opus();
    let mut before = warm(&model);
    // The ride's cause: the request's system text or tools changed.
    before.previous_surface = Some("s0");
    let plan = compaction
        .before_step("s1", &facts(), &provider, &before, &entries(), None)
        .await
        .unwrap();
    let rides = provider.calls("compaction.ride");
    assert_eq!(rides.len(), 1);
    assert_eq!(rides[0]["causes"], json!(["surface_change"]));
    assert_eq!(plan.view_version, Some(2));
    assert_eq!(
        mids(&plan),
        ["a1", "u2"],
        "the ride's view applies to this step"
    );
}

#[tokio::test]
async fn a_view_handed_over_applies_from_the_next_step() {
    let (_dir, compaction) = compaction();
    let provider = Provider::default().answer("compaction.setup", vec![json!({"answer": "ready"})]);
    let model = opus();
    let answer = compaction
        .serve(
            "s1",
            &facts(),
            "magic-context",
            "session.apply_view",
            json!({"view": drop_first_question(3)}),
            &entries(),
            None,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(answer, json!({"answer": "accepted"}));
    let plan = compaction
        .before_step("s1", &facts(), &provider, &warm(&model), &entries(), None)
        .await
        .unwrap();
    assert_eq!(plan.view_version, Some(3));
    assert_eq!(mids(&plan), ["a1", "u2"]);
}

#[tokio::test]
async fn a_provider_that_lost_the_session_gets_setup_again_and_no_replay_of_the_window() {
    let (_dir, compaction) = compaction();
    let provider = Provider::default()
        .answer("compaction.setup", vec![json!({"answer": "ready"})])
        .answer(
            "compaction.notice",
            vec![
                json!({"answer": "received"}),
                json!({"answer": "setup_required"}),
                json!({"answer": "received"}),
            ],
        );
    let model = opus();
    compaction
        .before_step("s1", &facts(), &provider, &warm(&model), &entries(), None)
        .await
        .unwrap();
    compaction
        .wrote("s1", &facts(), &provider, &entries(), None, 600_100)
        .await
        .unwrap();
    // A real conditions change elicits the notice that discovers the provider lost
    // the session; repeating an unchanged write no longer sends a notice.
    let mut changed = facts();
    changed.context_window += 1;
    compaction
        .wrote("s1", &changed, &provider, &entries(), None, 600_200)
        .await
        .unwrap();
    assert_eq!(
        provider.calls("compaction.setup").len(),
        2,
        "setup again after setup_required"
    );
    let notices = provider.calls("compaction.notice");
    assert_eq!(notices.len(), 3);
    assert!(
        notices[2]["entries"].as_array().is_none_or(Vec::is_empty),
        "after a new Setup the provider reads the entries itself; the notice replayed them: {}",
        notices[2]
    );
    assert_eq!(notices[2]["newest"]["mid"], "u2");
}

#[tokio::test]
async fn a_notice_in_flight_when_the_process_stopped_goes_again_with_its_events() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.db");
    {
        let (store, _ledger) = crate::tests::open(&path);
        let store = CompactionStore::open(store).unwrap();
        let mut stored = store.load("s1").unwrap();
        stored.setup.ready = true;
        stored.outbox.changed_from(2);
        let _ = stored.outbox.next(
            &entries(),
            None,
            super::Facts::conditions(&facts(), &entries(), None, &Default::default(), false),
            None,
            false,
        );
        assert!(stored.outbox.in_flight);
        store.put("s1", &stored).unwrap();
    }
    let (store, _ledger) = crate::tests::open(&path);
    let compaction = Compaction::new(CompactionStore::open(store).unwrap());
    let provider = Provider::default()
        .answer("compaction.setup", vec![json!({"answer": "ready"})])
        .answer("compaction.notice", vec![json!({"answer": "received"})]);
    // The restarted process sends no notice before it has set the session up itself.
    compaction
        .wrote("s1", &facts(), &provider, &entries(), None, 1)
        .await
        .unwrap();
    assert!(provider.calls("compaction.notice").is_empty());
    let model = opus();
    compaction
        .before_step("s1", &facts(), &provider, &warm(&model), &entries(), None)
        .await
        .unwrap();
    compaction
        .wrote("s1", &facts(), &provider, &entries(), None, 600_100)
        .await
        .unwrap();
    let notices = provider.calls("compaction.notice");
    assert_eq!(
        notices.len(),
        1,
        "the unanswered notice didn't block the next one"
    );
    assert_eq!(
        notices[0]["events"],
        json!([{"event": "transcript_changed", "from_ordinal": 2}]),
        "the events it carried go again"
    );
}

/// A notice left in flight by a stopped process holds back no later notice, whatever
/// the restarted process does first: a read, or an operation that changes nothing and so
/// saves nothing, such as the provider reading the session back.
#[tokio::test]
async fn a_notice_left_in_flight_is_released_even_when_nothing_is_saved_first() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.db");
    {
        let (store, _ledger) = crate::tests::open(&path);
        let store = CompactionStore::open(store).unwrap();
        let mut stored = store.load("s1").unwrap();
        stored.setup.ready = true;
        stored.outbox.wrote();
        let _ = stored.outbox.next(
            &entries(),
            None,
            super::Facts::conditions(&facts(), &entries(), None, &Default::default(), false),
            None,
            false,
        );
        assert!(stored.outbox.in_flight);
        store.put("s1", &stored).unwrap();
    }
    let (store, _ledger) = crate::tests::open(&path);
    let compaction = Compaction::new(CompactionStore::open(store).unwrap());
    assert_eq!(compaction.window_base("s1").unwrap(), None);
    let applied = compaction
        .serve(
            "s1",
            &facts(),
            "magic-context",
            "session.applied_view",
            json!({}),
            &entries(),
            None,
        )
        .await
        .unwrap();
    assert!(applied.is_some());
    let provider = Provider::default()
        .answer("compaction.setup", vec![json!({"answer": "ready"})])
        .answer("compaction.notice", vec![json!({"answer": "received"})]);
    // The restarted process sets the session up at its first step; the notice follows.
    let model = opus();
    compaction
        .before_step("s1", &facts(), &provider, &warm(&model), &entries(), None)
        .await
        .unwrap();
    compaction
        .wrote("s1", &facts(), &provider, &entries(), None, 600_100)
        .await
        .unwrap();
    assert_eq!(
        provider.calls("compaction.notice").len(),
        1,
        "the notice left in flight held back the next one"
    );
}

/// A model step whose views don't change writes no view: one that only records its
/// request rewrites the small progress row alone, and a step that changes nothing writes
/// nothing. A session's views can be megabytes, and a long session takes thousands of
/// steps.
#[tokio::test]
async fn a_step_that_changes_no_view_writes_none() {
    let (_dir, store, compaction) = counted();
    let provider = Provider::default().answer("compaction.setup", vec![json!({"answer": "ready"})]);
    let model = opus();
    compaction
        .serve(
            "s1",
            &facts(),
            "magic-context",
            "session.apply_view",
            json!({"view": drop_first_question(3)}),
            &entries(),
            None,
        )
        .await
        .unwrap()
        .unwrap();
    // The first step calls Setup and applies the view handed over.
    let plan = compaction
        .before_step("s1", &facts(), &provider, &warm(&model), &entries(), None)
        .await
        .unwrap();
    assert_eq!(plan.view_version, Some(3));
    compaction
        .rendered("s1", 1_000, Some(plan.plan.shown(&entries())), Some(10))
        .await
        .unwrap();
    let (views, state) = writes(&store);
    assert!(views > 0 && state > 0, "the first step stored nothing");

    let plan = compaction
        .before_step("s1", &facts(), &provider, &warm(&model), &entries(), None)
        .await
        .unwrap();
    assert_eq!(plan.view_version, Some(3));
    assert_eq!(
        writes(&store),
        (0, 0),
        "planning a step that changed nothing wrote"
    );
    compaction
        .rendered("s1", 2_000, Some(plan.plan.shown(&entries())), Some(10))
        .await
        .unwrap();
    assert_eq!(
        writes(&store),
        (0, 1),
        "recording the request wrote more than the progress row"
    );
    assert_eq!(
        compaction
            .writing_request("s1", 2_500)
            .await
            .unwrap()
            .map(|(at, _)| at),
        Some(2_000),
        "the request was recorded"
    );
    assert_eq!(provider.calls("compaction.setup").len(), 1);
}

/// The part numbers a request shows and the request itself are stored in one
/// transaction: when the request can't be stored, neither are its numbers. A request
/// recorded again with nothing new writes nothing.
#[tokio::test]
async fn a_requests_numbers_and_the_request_are_stored_together() {
    let (_dir, store, compaction) = counted();
    // Storing the request fails this once.
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "CREATE TABLE refuse(armed INTEGER NOT NULL);
                 INSERT INTO refuse VALUES(1);
                 CREATE TRIGGER refuse_request BEFORE INSERT ON runner_compaction_progress
                 WHEN (SELECT armed FROM refuse) BEGIN SELECT RAISE(ABORT, 'refused'); END;",
            )
        })
        .unwrap();
    let shown = crate::neutral::views::Shown::new(vec![1, 2, 3], 3);
    let failed = compaction
        .rendered_from("s1", 1_000, &entries(), shown.clone(), 10)
        .await;
    assert!(failed.is_err(), "{failed:?}");
    assert_eq!(
        compaction.numbered("s1", 1, 1_000).unwrap(),
        None,
        "the numbers were stored without their request"
    );
    store
        .with_conn(|conn| conn.execute("UPDATE refuse SET armed=0", []))
        .unwrap();
    writes(&store);
    compaction
        .rendered_from("s1", 1_000, &entries(), shown.clone(), 10)
        .await
        .unwrap();
    assert_eq!(
        compaction.numbered("s1", 1, 1_000).unwrap(),
        Some(("u1".to_owned(), "text".to_owned()))
    );
    assert_eq!(writes(&store), (0, 1));
    compaction
        .rendered_from("s1", 1_000, &entries(), shown, 10)
        .await
        .unwrap();
    assert_eq!(
        writes(&store),
        (0, 0),
        "a request already recorded was written again"
    );
    assert_eq!(compaction.load("s1").unwrap().requests.len(), 1);
}

/// A reply is produced under the view of the latest request rendered before the host
/// stamped it: none before any view applies, the applied one after. Once attributed it
/// is kept, even after the requests it was attributed by are no longer kept.
#[tokio::test]
async fn each_reply_is_attributed_the_view_its_request_was_rendered_under() {
    let (_dir, compaction) = compaction();
    let provider = Provider::default()
        .answer("compaction.setup", vec![json!({"answer": "ready"})])
        .answer(
            "compaction.ride",
            vec![json!({"answer": "view", "view": drop_first_question(2)})],
        );
    let model = opus();
    compaction.rendered("s1", 1_000, None, None).await.unwrap();
    let mut before = warm(&model);
    // The ride's cause: the request's system text or tools changed.
    before.previous_surface = Some("s0");
    compaction
        .before_step("s1", &facts(), &provider, &before, &entries(), None)
        .await
        .unwrap();
    compaction.rendered("s1", 2_000, None, None).await.unwrap();
    let replies = vec![
        ("before".to_owned(), 500),
        ("unviewed".to_owned(), 1_500),
        ("viewed".to_owned(), 2_500),
    ];
    let attributed = compaction.generated_under("s1", &replies).await.unwrap();
    assert_eq!(attributed.len(), 1, "{attributed:?}");
    assert_eq!(attributed["viewed"].version, 2);

    for at in 0..super::RENDERED_KEPT as u64 {
        compaction
            .rendered("s1", 3_000 + at, None, None)
            .await
            .unwrap();
    }
    let attributed = compaction.generated_under("s1", &replies).await.unwrap();
    assert_eq!(attributed["viewed"].version, 2, "an attribution is kept");
    assert!(!attributed.contains_key("unviewed"));
}

/// A step reads the attributions of only the replies it maps, and the session's state
/// it loads on every step doesn't hold them, so it doesn't grow with each turn taken.
/// One recorded by a build that kept them in that state moves out on first read.
#[tokio::test]
async fn attributions_stay_out_of_the_state_each_step_loads() {
    let (_dir, compaction) = compaction();
    let view = cortexkit_role_compaction::view::AppliedView::new(7, "c");
    let mut stored = compaction.load("s1").unwrap();
    Arc::make_mut(&mut stored.views)
        .generated_under
        .insert("legacy".into(), view.clone());
    compaction.save("s1", &mut stored).unwrap();
    compaction.rendered("s1", 1_000, None, None).await.unwrap();

    let attributed = compaction
        .generated_under("s1", &[("legacy".to_owned(), 900)])
        .await
        .unwrap();
    assert_eq!(
        attributed.get("legacy"),
        Some(&view),
        "a recorded attribution was lost"
    );
    assert!(
        compaction
            .load("s1")
            .unwrap()
            .views
            .generated_under
            .is_empty(),
        "attributions stay in the state every step loads"
    );
    let other = compaction
        .generated_under("s1", &[("another".to_owned(), 900)])
        .await
        .unwrap();
    assert!(
        !other.contains_key("legacy"),
        "a step got attributions for replies it doesn't map: {other:?}"
    );
}

/// A notice and a ride carry the prompt size the newest request reported: the newest
/// assistant entry that carries one. Without it the provider can't tell how full the
/// window is.
#[tokio::test]
async fn notices_and_rides_carry_the_newest_reported_prompt_size() {
    let (_dir, compaction) = compaction();
    let messages = vec![
        json!({"id": "u1", "type": "user", "time": {"created": 1}, "text": "hello"}),
        json!({"id": "a1", "type": "assistant", "time": {"created": 2},
               "tokens": {"input": 100, "output": 5, "cache": {"read": 900, "write": 50}},
               "content": [{"type": "text", "text": "hi"}]}),
        json!({"id": "u2", "type": "user", "time": {"created": 3}, "text": "again"}),
    ];
    let mut entries = opencode2::entries(&messages, 1, &Known::default()).unwrap();
    number(0, &mut entries);
    let provider = Provider::default()
        .answer("compaction.setup", vec![json!({"answer": "ready"})])
        .answer("compaction.notice", vec![json!({"answer": "received"})])
        .answer("compaction.ride", vec![json!({"answer": "nothing"})]);
    let model = opus();
    let mut before = warm(&model);
    before.previous_surface = Some("older");
    compaction
        .before_step("s1", &facts(), &provider, &before, &entries, None)
        .await
        .unwrap();
    compaction
        .wrote("s1", &facts(), &provider, &entries, None, 600_100)
        .await
        .unwrap();
    let ride = &provider.calls("compaction.ride")[0];
    assert_eq!(ride["conditions"]["last_prompt_tokens"], 1050, "{ride}");
    let notice = &provider.calls("compaction.notice")[0];
    assert_eq!(notice["conditions"]["last_prompt_tokens"], 1050, "{notice}");
}

/// A notice carries the newest request's system-text and tool-definition counts, marked
/// inexact because the host renders them; a ride never does.
#[tokio::test]
async fn notices_carry_the_surface_counts_and_rides_do_not() {
    let (_dir, compaction) = compaction();
    let provider = Provider::default()
        .answer("compaction.setup", vec![json!({"answer": "ready"})])
        .answer("compaction.notice", vec![json!({"answer": "received"})])
        .answer("compaction.ride", vec![json!({"answer": "nothing"})]);
    let mut facts = facts();
    let tools = json!([
        {"name":"board","description":"The board.","input_schema":{"type":"object"},
         "definition_digest":"a0123456789bcdef".repeat(8), "provider":"prefrontal-core",
         "schema_digest":"fedcba9876543210".repeat(4), "registration_id":"reg-board",
         "registered_at_ms": 12345, "capabilities":[], "title":"Board"},
        {"name":"read","description":"Read a file.","input_schema":{"type":"object","properties":{"path":{"type":"string"}}},
         "definition_digest":"b0123456789acdef".repeat(8), "provider":"aft",
         "schema_digest":"edcba9876543210f".repeat(4), "registration_id":"reg-read",
         "registered_at_ms":12346, "capabilities":[], "title":"Read"}
    ]);
    let offered = [
        json!({"name":"board","description":"The board.","input_schema":{"type":"object"}}),
        json!({"name":"read","description":"Read a file.","input_schema":{"type":"object","properties":{"path":{"type":"string"}}}}),
    ];
    let family = crate::neutral::counts::TokenFamily::for_model(&facts.model);
    let expected: u64 = offered
        .iter()
        .map(|tool| family.count(&tool.to_string()).unwrap())
        .sum();
    let stored = family.count(&tools.to_string()).unwrap();
    facts.surface = super::SurfaceCounts::count(&facts.model, "You are the plan's agent.", &tools);
    let counts = facts.surface.expect("the Anthropic family is built in");
    assert_eq!(
        counts.tools, expected,
        "notice must sum only offered definitions"
    );
    assert!(
        counts.tools < stored,
        "registration metadata must not count"
    );
    eprintln!("SURFACE_FIXTURE system={} stored_tools={stored} offered_tools={expected} stored_bytes_estimate={} offered_bytes_estimate={}", counts.system,
        ("You are the plan's agent.".len() + tools.to_string().len()) / 4,
        ("You are the plan's agent.".len() + offered.iter().map(|tool| tool.to_string().len()).sum::<usize>()) / 4);
    assert!(
        counts.system > 0 && counts.tools > counts.system,
        "{counts:?}"
    );
    let model = opus();
    let mut before = warm(&model);
    before.previous_surface = Some("older");
    compaction
        .before_step("s1", &facts, &provider, &before, &entries(), None)
        .await
        .unwrap();
    compaction
        .wrote("s1", &facts, &provider, &entries(), None, 600_100)
        .await
        .unwrap();
    let notice = &provider.calls("compaction.notice")[0]["conditions"];
    assert_eq!(
        notice["system_tokens"],
        json!({"count": counts.system, "exact": false})
    );
    assert_eq!(
        notice["tools_tokens"],
        json!({"count": counts.tools, "exact": false})
    );
    let ride = &provider.calls("compaction.ride")[0]["conditions"];
    assert!(
        ride.get("system_tokens").is_none() && ride.get("tools_tokens").is_none(),
        "{ride}"
    );
}

#[tokio::test]
async fn notices_split_persistent_note_counts_only_for_declaring_providers() {
    for declared in [false, true] {
        let (_dir, compaction) = compaction();
        let mut provider = Provider::default()
            .answer("compaction.setup", vec![json!({"answer": "ready"})])
            .answer("compaction.notice", vec![json!({"answer": "received"})])
            .answer("compaction.ride", vec![json!({"answer": "nothing"})]);
        provider.notes_tokens = declared;
        let mut facts = facts();
        facts.surface = Some(super::SurfaceCounts {
            system: 100,
            tools: 20,
        });
        facts.notes_tokens = Some(25);
        let model = opus();
        let mut before = warm(&model);
        before.previous_surface = Some("older");
        compaction
            .before_step("s1", &facts, &provider, &before, &entries(), None)
            .await
            .unwrap();
        assert_eq!(compaction.load("s1").unwrap().setup.notes_tokens, declared);
        compaction
            .wrote("s1", &facts, &provider, &entries(), None, 600_100)
            .await
            .unwrap();
        let notice = &provider.calls("compaction.notice")[0]["conditions"];
        assert_eq!(
            notice["system_tokens"],
            json!({"count": if declared { 100 } else { 125 }, "exact": false})
        );
        assert_eq!(notice["tools_tokens"], json!({"count": 20, "exact": false}));
        if declared {
            assert_eq!(notice["notes_tokens"], json!({"count": 25, "exact": false}));
        } else {
            assert!(notice.get("notes_tokens").is_none(), "{notice}");
        }
        let ride = &provider.calls("compaction.ride")[0]["conditions"];
        assert!(
            ride.get("notes_tokens").is_none() && ride.get("system_tokens").is_none(),
            "{ride}"
        );
        for notes in [Some(0), None] {
            facts.notes_tokens = notes;
            compaction
                .wrote("s1", &facts, &provider, &entries(), None, 600_200)
                .await
                .unwrap();
            let notices = provider.calls("compaction.notice");
            let notice = &notices.last().unwrap()["conditions"];
            assert_eq!(notice["tools_tokens"], json!({"count": 20, "exact": false}));
            if declared || notes.is_some() {
                assert_eq!(
                    notice["system_tokens"],
                    json!({"count": 100, "exact": false})
                );
            } else {
                assert!(
                    notice.get("system_tokens").is_none(),
                    "the combined count is unknown: {notice}"
                );
            }
            if declared && notes.is_some() {
                assert_eq!(notice["notes_tokens"], json!({"count": 0, "exact": false}));
            } else {
                assert!(notice.get("notes_tokens").is_none(), "{notice}");
            }
        }
    }
}

/// A session set up while its provider didn't declare separate note counts gets them from
/// the provider's next notice once it does (a new build of it), with no new Setup: the
/// declaration is read from the catalog when notices go out, not only at Setup.
#[tokio::test]
async fn a_provider_that_starts_declaring_note_counts_gets_them_without_a_new_setup() {
    let (_dir, compaction) = compaction();
    let before = Provider::default()
        .answer("compaction.setup", vec![json!({"answer": "ready"})])
        .answer("compaction.ride", vec![json!({"answer": "nothing"})]);
    let mut facts = facts();
    facts.surface = Some(super::SurfaceCounts {
        system: 100,
        tools: 20,
    });
    facts.notes_tokens = Some(25);
    let model = opus();
    let mut step = warm(&model);
    step.previous_surface = Some("older");
    compaction
        .before_step("s1", &facts, &before, &step, &entries(), None)
        .await
        .unwrap();
    assert!(!compaction.load("s1").unwrap().setup.notes_tokens);
    let mut after =
        Provider::default().answer("compaction.notice", vec![json!({"answer": "received"})]);
    after.notes_tokens = true;
    compaction
        .wrote("s1", &facts, &after, &entries(), None, 600_100)
        .await
        .unwrap();
    assert!(after.calls("compaction.setup").is_empty(), "no new Setup");
    let notice = &after.calls("compaction.notice")[0]["conditions"];
    assert_eq!(notice["notes_tokens"], json!({"count": 25, "exact": false}));
    assert_eq!(
        notice["system_tokens"],
        json!({"count": 100, "exact": false})
    );
}

/// A moved session's replies from before the move measured requests another host sent,
/// over history the provider's first view has cut: its conditions carry no prompt size
/// until a reply after the move reports one.
#[test]
fn a_moved_session_reports_no_prompt_size_from_before_its_move() {
    let reply = |id: &str, input: u64| {
        json!({"id": id, "type": "assistant", "time": {"created": 2},
               "tokens": {"input": input, "output": 5, "cache": {"read": 0, "write": 0}},
               "content": [{"type": "text", "text": "hi"}]})
    };
    let question =
        |id: &str| json!({"id": id, "type": "user", "time": {"created": 1}, "text": "hello"});
    let moved = crate::neutral::views::Moved {
        through: "old".into(),
        checkpoint: 0,
    };
    let mut before_move = vec![question("u0"), reply("old", 635_507)];
    let mut entries = opencode2::entries(&before_move, 1, &Known::default()).unwrap();
    number(0, &mut entries);
    let conditions = serde_json::to_value(facts().conditions(
        &entries,
        Some(&moved),
        &Default::default(),
        false,
    ))
    .unwrap();
    assert!(
        conditions.get("last_prompt_tokens").is_none(),
        "{conditions}"
    );
    before_move.extend([question("u1"), reply("new", 1_000)]);
    let mut entries = opencode2::entries(&before_move, 1, &Known::default()).unwrap();
    number(0, &mut entries);
    let conditions = serde_json::to_value(facts().conditions(
        &entries,
        Some(&moved),
        &Default::default(),
        false,
    ))
    .unwrap();
    assert_eq!(conditions["last_prompt_tokens"], 1_000, "{conditions}");
}

/// A request's size is judged against what the provider measured: the newest reply's
/// prompt size, plus how much the runner's own estimate grew since the request that wrote
/// that reply. An estimate that runs high by the same amount both times cancels out, a
/// view that dropped parts since makes it shrink, and with no measured reply, or no
/// estimate kept for its request, the runner's own estimate stands.
#[test]
fn a_request_is_sized_from_the_providers_measure_plus_the_change_since() {
    let mut entries = entries();
    let reply = entries.len() - 1;
    let mut usage = cortexkit_role_compaction::read::StepUsage::default();
    usage.prompt_tokens = Some(1_000);
    entries[reply].usage = Some(usage);
    entries[reply].written_at = 50;
    let request = |at_ms: u64, estimate: Option<u64>| crate::neutral::views::Rendered {
        at_ms,
        view: None,
        shown: None,
        estimate,
    };
    let kept = [
        request(10, Some(9_000)),
        request(40, Some(2_200)),
        request(60, Some(1)),
    ];
    let fills = super::StepFills::default();
    assert_eq!(
        super::measured_estimate(&entries, &fills, &kept, 2_500, &super::Unasked::none()),
        1_300,
        "it grew by 300"
    );
    assert_eq!(
        super::measured_estimate(&entries, &fills, &kept, 2_000, &super::Unasked::none()),
        800,
        "a view dropped 200"
    );
    assert_eq!(
        super::measured_estimate(
            &entries,
            &fills,
            &[request(40, None)],
            2_500,
            &super::Unasked::none()
        ),
        2_500,
        "no estimate was kept for the request that wrote the reply"
    );
    entries[reply].usage = None;
    assert_eq!(
        super::measured_estimate(&entries, &fills, &kept, 2_500, &super::Unasked::none()),
        2_500,
        "nothing measured"
    );
}

/// A reply whose request went out without asking the module has no estimate kept for
/// that request: the latest kept one is an earlier request's. The mark the plugin's
/// report left says so, and the request's estimate is the earlier one's plus what was
/// written between the two renders. Under another view than the kept request names, the
/// reading goes on to an older reply whose own request is kept. Without a mark the
/// earlier estimate is taken as the reply's own, which reads high.
#[test]
fn a_reply_to_a_request_that_did_not_ask_is_sized_from_what_it_appended() {
    use cortexkit_role_compaction::view::AppliedView;
    let rows = vec![
        json!({"id": "u1", "type": "user", "time": {"created": 1}, "text": "hello"}),
        json!({"id": "a1", "type": "assistant", "time": {"created": 20},
               "content": [{"type": "text", "text": "first"}]}),
        json!({"id": "a2", "type": "assistant", "time": {"created": 40},
               "content": [{"type": "text", "text": "second"}]}),
    ];
    let mut entries = opencode2::entries(&rows, 1, &Known::default()).unwrap();
    number(0, &mut entries);
    let measured = |prompt: u64| {
        let mut usage = cortexkit_role_compaction::read::StepUsage::default();
        usage.prompt_tokens = Some(prompt);
        Some(usage)
    };
    entries[1].usage = measured(1_000);
    entries[2].usage = measured(1_400);
    let view = |version: u64| -> AppliedView {
        serde_json::from_value(json!({"version": version, "checksum": format!("view-{version}")}))
            .unwrap()
    };
    // One request asked, at 10, estimated at 2,000 under view 1. The reply at 20 is its
    // own; the reply at 40 was written by a request rendered at 30 that did not ask.
    let kept = [crate::neutral::views::Rendered {
        at_ms: 10,
        view: Some(view(1)),
        shown: None,
        estimate: Some(2_000),
    }];
    let fills = super::StepFills::default();
    let asked: std::cell::RefCell<Vec<(usize, u64, u64)>> = Default::default();
    let grown = |reply: usize, from: u64, to: u64| {
        asked.borrow_mut().push((reply, from, to));
        Some(300)
    };
    let under = view(1);
    let reading = |marks: &[u64], under: Option<&AppliedView>| {
        super::measured_estimate(
            &entries,
            &fills,
            &kept,
            2_500,
            &super::Unasked {
                marks,
                view: under,
                grown: &grown,
            },
        )
    };
    assert_eq!(
        reading(&[30], Some(&under)),
        1_600,
        "1,400 measured for a request estimated at 2,000 + 300; 200 more since"
    );
    assert_eq!(
        *asked.borrow(),
        [(2, 10, 30)],
        "what was written before the reply, after the kept request and up to the mark"
    );
    let other = view(2);
    assert_eq!(
        reading(&[30], Some(&other)),
        1_500,
        "another view: the older reply, whose own request is kept, anchors it"
    );
    assert_eq!(
        reading(&[], Some(&under)),
        1_900,
        "no mark: the earlier request's estimate is taken as the reply's own"
    );
}

/// A question, then `replies` replies, the `n`th measured at a prompt of `1_000 * n`
/// tokens, as OpenCode 2 stores them: the session's transcript after each of its steps
/// has replied.
fn measured(replies: u64) -> Vec<Entry> {
    let mut messages =
        vec![json!({"id": "u1", "type": "user", "time": {"created": 1}, "text": "hello"})];
    for n in 1..=replies {
        messages.push(json!({"id": format!("a{n}"), "type": "assistant",
            "time": {"created": 1 + n},
            "tokens": {"input": 1_000 * n, "output": 5, "cache": {"read": 0, "write": 0}},
            "content": [{"type": "text", "text": format!("reply {n}")}]}));
    }
    let mut entries = opencode2::entries(&messages, 1, &Known::default()).unwrap();
    number(0, &mut entries);
    entries
}

/// A view that puts a summary first and keeps everything else.
fn summarised(version: u64) -> View {
    use cortexkit_role_compaction::read::Role;
    use cortexkit_role_compaction::view::{InsertAt, InsertedMessage};
    View::seal(
        version,
        vec![Edit::new(
            version,
            EditOp::Insert {
                at: InsertAt::Start,
                message: InsertedMessage::new("head", Role::User, vec!["summary".into()]),
            },
        )],
    )
}

/// Hand `view` over to `compaction` as the session's provider does; the next step
/// applies it.
async fn hand_over(compaction: &Compaction, view: View, entries: &[Entry]) {
    let answer = compaction
        .serve(
            "s1",
            &facts(),
            "magic-context",
            "session.apply_view",
            json!({"view": view}),
            entries,
            None,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(answer["answer"], "accepted", "{answer}");
}

/// The newest call to `method` `provider` received.
fn newest(provider: &Provider, method: &str) -> Value {
    provider
        .calls(method)
        .pop()
        .unwrap_or_else(|| panic!("no {method} call"))
}

/// A step of session `s1` over `entries`; answers the version of the view it renders
/// with.
async fn step_over(
    compaction: &Compaction,
    provider: &Provider,
    before: &Before<'_>,
    entries: &[Entry],
) -> Option<u64> {
    compaction
        .before_step("s1", &facts(), provider, before, entries, None)
        .await
        .unwrap()
        .view_version
}

/// Session `s1`'s transcript is now `entries`: the notice that sends.
async fn notice_of(compaction: &Compaction, provider: &Provider, entries: &[Entry]) -> Value {
    compaction
        .wrote("s1", &facts(), provider, entries, None, 600_100)
        .await
        .unwrap();
    newest(provider, "compaction.notice")
}

/// A prompt-size reading names the view its request was rendered with: 0 for a request
/// rendered with none, and the older view for a reply whose request went out before the
/// provider's newest view applied. That is what Magic Context saw: it applied a view, a
/// notice then reported a reading taken on the request before it, and, taking that
/// reading as current, it built another view for nothing. The ride before a step reads
/// the same way.
#[tokio::test]
async fn a_reading_names_the_view_its_request_was_rendered_with() {
    let (_dir, compaction) = compaction();
    let provider = Provider::default()
        .answer("compaction.setup", vec![json!({"answer": "ready"})])
        .answer("compaction.notice", vec![json!({"answer": "received"})])
        .answer("compaction.ride", vec![json!({"answer": "nothing"})]);
    let model = opus();
    let warm = warm(&model);

    // A step rendered with no view applied; its reply is measured.
    assert_eq!(
        step_over(&compaction, &provider, &warm, &measured(0)).await,
        None
    );
    let after = notice_of(&compaction, &provider, &measured(1)).await;
    assert_eq!(after["conditions"]["last_prompt_tokens"], 1_000, "{after}");
    assert_eq!(after["conditions"]["last_prompt_view"], 0, "{after}");

    // A step rendered with view 5; its reply is stored, then view 6 is handed over and
    // the next step renders with it, its own reply not yet in.
    hand_over(&compaction, summarised(5), &measured(1)).await;
    assert_eq!(
        step_over(&compaction, &provider, &warm, &measured(1)).await,
        Some(5)
    );
    hand_over(&compaction, summarised(6), &measured(2)).await;
    // A new surface rides, and the step renders with view 6 when the ride brings none.
    let mut riding = warm.clone();
    riding.previous_surface = Some("older");
    assert_eq!(
        step_over(&compaction, &provider, &riding, &measured(2)).await,
        Some(6)
    );
    let ride = newest(&provider, "compaction.ride");
    assert_eq!(ride["applied_view"]["version"], 6, "{ride}");
    assert_eq!(ride["conditions"]["last_prompt_tokens"], 2_000, "{ride}");
    assert_eq!(
        ride["conditions"]["last_prompt_view"], 5,
        "the ride's reading came from the request rendered with view 5: {ride}"
    );
    let stale = notice_of(&compaction, &provider, &measured(2)).await;
    assert_eq!(stale["applied_view"]["version"], 6, "{stale}");
    assert_eq!(stale["conditions"]["last_prompt_tokens"], 2_000, "{stale}");
    assert_eq!(
        stale["conditions"]["last_prompt_view"], 5,
        "the notice's reading came from the request rendered with view 5: {stale}"
    );

    // The reply to the step rendered with view 6.
    let current = notice_of(&compaction, &provider, &measured(3)).await;
    assert_eq!(
        current["conditions"]["last_prompt_tokens"], 3_000,
        "{current}"
    );
    assert_eq!(current["conditions"]["last_prompt_view"], 6, "{current}");
}

/// A runner that started after a reply's request was rendered can't tell which view that
/// request was rendered with: its reading names none, neither the view applied now nor
/// the absence of one.
#[tokio::test]
async fn a_reading_from_before_a_restart_names_no_view() {
    let dir = tempfile::tempdir().unwrap();
    let (store, _ledger) = crate::tests::open(&dir.path().join("store.db"));
    let provider = Provider::default()
        .answer("compaction.setup", vec![json!({"answer": "ready"})])
        .answer("compaction.notice", vec![json!({"answer": "received"})]);
    let model = opus();
    let first = Compaction::new(CompactionStore::open(store.clone()).unwrap());
    step_over(&first, &provider, &warm(&model), &measured(0)).await;
    hand_over(&first, summarised(1), &measured(0)).await;
    assert_eq!(
        step_over(&first, &provider, &warm(&model), &measured(0)).await,
        Some(1)
    );
    drop(first);

    // The reply to that request is stored, the module restarts, and the session's next
    // step sets it up again; the notice after it reports the reply's reading.
    let restarted = Compaction::new(CompactionStore::open(store).unwrap());
    step_over(&restarted, &provider, &warm(&model), &measured(1)).await;
    let notice = notice_of(&restarted, &provider, &measured(1)).await;
    assert_eq!(notice["applied_view"]["version"], 1, "{notice}");
    assert_eq!(
        notice["conditions"]["last_prompt_tokens"], 1_000,
        "{notice}"
    );
    assert!(
        notice["conditions"].get("last_prompt_view").is_none(),
        "a reading whose request this runner never rendered names a view: {notice}"
    );
}

/// The notices the runner builds from a reading and the step that rendered its request
/// are the compaction contract's own samples: `notice-last-prompt-view-request.json` and
/// `notice-last-prompt-no-view-request.json` from cortexkit-role-compaction 0.3.1's
/// `test-vectors/compaction-v2/`, copied unchanged into `vectors/` (their checksums are
/// checked below).
#[test]
fn prompt_view_notices_match_the_contracts_samples() {
    use cortexkit_role_compaction::notice::NoticeRequest;
    use cortexkit_role_compaction::view::AppliedView;
    use cortexkit_role_compaction::{ops, wire};
    let facts = Facts {
        model: ModelRef::new("example-provider", "example-model").with_variant("standard"),
        context_window: 32_768,
        output_reserve: 4_096,
        ..facts()
    };
    let messages = [
        json!({"id": "u1", "type": "user", "time": {"created": 1}, "text": "hello"}),
        json!({"id": "a1", "type": "assistant", "time": {"created": 2},
               "tokens": {"input": 1_024, "output": 5, "cache": {"read": 0, "write": 0}},
               "content": [{"type": "text", "text": "hi"}]}),
    ];
    let mut entries = opencode2::entries(&messages, 1, &Known::default()).unwrap();
    number(0, &mut entries);
    let samples = [
        (
            include_str!("vectors/notice-last-prompt-view-request.json"),
            "4a85e1662391811f9b378a040732b5ecf8b12256afbbbc26f2e2f59bcd33b005",
            Some(7),
        ),
        (
            include_str!("vectors/notice-last-prompt-no-view-request.json"),
            "966ca256988f4befdac6c596b4d56192dcea903dfb2a205424a84f69582c745b",
            None,
        ),
    ];
    for (sample, checksum, view) in samples {
        use sha2::Digest;
        let digest: String = sha2::Sha256::digest(sample.as_bytes())
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        assert_eq!(digest, checksum, "the copied sample was changed");
        let steps = super::prompt_view::RenderedSteps::default();
        // The question was the newest message when the step answered.
        steps.record("s1", entries[0].ordinal, view);
        let conditions = facts.notice_conditions(&entries, None, &steps.of("s1"), false, false);
        let notice = match view {
            Some(version) => NoticeRequest::new(3, conditions).with_applied_view(AppliedView::new(
                version,
                "149314d963cdc8e13e724d10c2c98d225153d93b568003de01ba8430a6882bf7",
            )),
            None => NoticeRequest::new(4, conditions),
        };
        let encoded: Value =
            serde_json::from_slice(&wire::encode(ops::COMPACTION_NOTICE, &notice)).unwrap();
        let expected: Value = serde_json::from_str(sample).unwrap();
        assert_eq!(encoded, expected);
    }
}

/// Session `s1`'s stored views are `views`, as a step earlier than this one left them.
fn store_views(compaction: &Compaction, views: crate::neutral::views::Views) {
    let stored = super::Stored {
        views: Arc::new(views),
        ..Default::default()
    };
    compaction.store.put("s1", &stored).unwrap();
}

/// A view that drops message `mid`.
fn dropping(version: u64, mid: &str) -> View {
    View::seal(
        version,
        vec![Edit::new(
            version,
            EditOp::Drop {
                mid: mid.into(),
                part: None,
            },
        )],
    )
}

/// A question of 40,000 bytes, its reply and a second question: the first question is
/// most of the history a request sends.
fn long_question() -> Vec<Entry> {
    let messages = vec![
        json!({"id": "u1", "type": "user", "time": {"created": 1}, "text": "q".repeat(40_000)}),
        json!({"id": "a1", "type": "assistant", "time": {"created": 2},
               "content": [{"type": "text", "text": "hi"}]}),
        json!({"id": "u2", "type": "user", "time": {"created": 3}, "text": "again"}),
    ];
    let mut entries = opencode2::entries(&messages, 1, &Known::default()).unwrap();
    number(0, &mut entries);
    entries
}

/// A step whose system text and tools take 160,000 tokens of the 168,000 the model's
/// window leaves for a request: [`long_question`]'s history, about 10,000 tokens, puts it
/// over, and a view without its first question brings it back under.
fn over(model: &ModelRef) -> Before<'_> {
    let mut before = warm(model);
    before.request_tokens = 160_000;
    before
}

/// A removed message invalidates its applied view once, without keeping the session
/// from mapping without a view. Report the dropped version, not subsequent viewless steps.
#[tokio::test]
async fn a_dropped_applied_view_is_warned_and_counted_once() {
    let (lines, _guard) = crate::logging::tests::Lines::of(&[
        "refused a compaction view; the provider's next notice says why",
    ]);
    let (_dir, compaction) = compaction();
    let provider = Provider::default()
        .answer("compaction.setup", vec![json!({"answer": "ready"})])
        .answer("compaction.notice", vec![json!({"answer": "received"})]);
    store_views(
        &compaction,
        crate::neutral::views::Views {
            applied: Some(dropping(2, "reverted")),
            ..Default::default()
        },
    );
    assert_eq!(compaction.dropped_applied_views(), 0);
    assert_eq!(
        step_over(&compaction, &provider, &warm(&opus()), &entries()).await,
        None
    );
    assert!(compaction.load("s1").unwrap().views.applied.is_none());
    assert_eq!(compaction.dropped_applied_views(), 1);
    assert_eq!(
        step_over(&compaction, &provider, &warm(&opus()), &entries()).await,
        None
    );
    assert_eq!(compaction.dropped_applied_views(), 1);
    let logged = lines.taken();
    assert_eq!(logged.len(), 1, "{logged:?}");
    assert_eq!(logged[0].target, "compaction");
    assert_eq!(logged[0].fields["session"], "s1");
    assert_eq!(logged[0].fields["version"], "2");
    assert_eq!(logged[0].fields["when"], "applied view");
}

/// A session moved here from another host whose applied view stops fitting (a revert
/// removed a message it names) has no request to send without a view: its history is the
/// old host's whole session. The step is withheld from the model, with a warning naming
/// the session and why, and the provider is still told the view was dropped. With Setup
/// ready and a view applied again, the session's steps go out.
#[tokio::test]
async fn a_moved_sessions_step_whose_view_was_dropped_is_withheld() {
    let (lines, _guard) = crate::logging::tests::Lines::of(&[
        "refused a step before it reached the model; its run ends compaction_unavailable",
    ]);
    let (_dir, compaction) = compaction();
    let provider = Provider::default()
        .answer("compaction.setup", vec![json!({"answer": "ready"})])
        .answer("compaction.notice", vec![json!({"answer": "received"})]);
    let model = opus();
    store_views(
        &compaction,
        crate::neutral::views::Views {
            applied: Some(dropping(2, "reverted")),
            moved: Some(crate::neutral::views::Moved {
                through: "a1".into(),
                checkpoint: 100,
            }),
            ..Default::default()
        },
    );
    let error = compaction
        .before_step("s1", &facts(), &provider, &warm(&model), &entries(), None)
        .await
        .expect_err("a moved session's step rendered without a view");
    assert!(super::is_withheld(&error), "{error}");
    assert!(compaction.load("s1").unwrap().views.applied.is_none());
    let logged = lines.taken();
    assert_eq!(logged.len(), 1, "{logged:?}");
    assert_eq!(logged[0].target, "compaction");
    assert_eq!(logged[0].fields["session"], "s1");
    assert!(
        logged[0].fields["reason"].contains("moved here"),
        "{logged:?}"
    );
    let notice = notice_of(&compaction, &provider, &entries()).await;
    assert!(
        notice["events"].to_string().contains("view_refused"),
        "the provider wasn't told the view was dropped: {notice}"
    );

    // A moved session's view cuts through its move's cut or later (MV7).
    hand_over(&compaction, cutting(3, "a1"), &entries()).await;
    assert_eq!(
        step_over(&compaction, &provider, &warm(&model), &entries()).await,
        Some(3)
    );
}

/// A session whose host wrote its compaction marker loads only the messages after the
/// marker: with no applied view its step is withheld too, while a session with neither a
/// marker written nor a move renders its whole transcript, as before its first view.
#[tokio::test]
async fn a_step_past_a_written_marker_without_a_view_is_withheld() {
    let (_dir, compaction) = compaction();
    let provider = Provider::default().answer("compaction.setup", vec![json!({"answer": "ready"})]);
    let model = opus();
    let marker = |written: bool| crate::neutral::views::Marker {
        version: 1,
        through: "a1".into(),
        id: "marker".into(),
        checkpoint: 2,
        asked_at_ms: 0,
        written,
    };
    store_views(
        &compaction,
        crate::neutral::views::Views {
            marker: Some(marker(true)),
            ..Default::default()
        },
    );
    let error = compaction
        .before_step("s1", &facts(), &provider, &warm(&model), &entries(), None)
        .await
        .expect_err("a step past a written marker rendered without a view");
    assert!(super::is_withheld(&error), "{error}");
    assert!(error.contains("marker"), "{error}");

    // A marker asked for and not written yet cuts nothing.
    store_views(
        &compaction,
        crate::neutral::views::Views {
            marker: Some(marker(false)),
            ..Default::default()
        },
    );
    let plan = compaction
        .before_step("s1", &facts(), &provider, &warm(&model), &entries(), None)
        .await
        .unwrap();
    assert_eq!(plan.view_version, None);
    assert_eq!(mids(&plan), ["u1", "a1", "u2"]);
}

/// The runner's estimate decides nothing (compaction contract RD4): a request it
/// estimates over the model's usable window goes out, with no ride and no refusal. Only
/// the model provider's own length refusal says a request didn't fit.
#[tokio::test]
async fn a_request_estimated_over_the_window_goes_out_without_a_ride_or_refusal() {
    let model = opus();
    let (_dir, compaction) = compaction();
    let provider = Provider::default()
        .answer("compaction.setup", vec![json!({"answer": "ready"})])
        .answer("compaction.ride", vec![json!({"answer": "nothing"})]);
    let plan = compaction
        .before_step(
            "s1",
            &facts(),
            &provider,
            &over(&model),
            &long_question(),
            None,
        )
        .await
        .expect("a request the runner estimates over the window is sent");
    assert!(plan.estimate > 168_000, "{}", plan.estimate);
    assert!(provider.calls("compaction.ride").is_empty());
    assert!(plan.rode.is_empty());
    assert_eq!(mids(&plan), ["u1", "a1", "u2"]);
}

/// A model provider's length refusal kept for the session makes its next request ride
/// `over_limit` with the provider's count, never the runner's estimate, and only once:
/// after a ride that brought no view, no later request rides on it, though it stays kept
/// until a view applies. A refusal that stated no count rides without one.
#[tokio::test]
async fn a_kept_length_refusal_rides_once_with_the_providers_count() {
    let model = opus();
    for count in [Some(213_456), None] {
        let (_dir, compaction) = compaction();
        let provider = Provider::default()
            .answer("compaction.setup", vec![json!({"answer": "ready"})])
            .answer("compaction.ride", vec![json!({"answer": "nothing"})]);
        compaction.keep_length_refusal("s1", count).await.unwrap();
        assert!(compaction.refusal_rides("s1").unwrap());
        let plan = compaction
            .before_step("s1", &facts(), &provider, &warm(&model), &entries(), None)
            .await
            .unwrap();
        assert_eq!(plan.rode, ["OverLimit"]);
        let rides = provider.calls("compaction.ride");
        assert_eq!(rides.len(), 1);
        assert_eq!(rides[0]["causes"], json!(["over_limit"]));
        assert_eq!(
            rides[0].get("request_tokens").and_then(Value::as_u64),
            count
        );
        assert!(!compaction.refusal_rides("s1").unwrap());
        assert!(compaction
            .load("s1")
            .unwrap()
            .setup
            .length_refusal
            .is_some());
        compaction
            .before_step("s1", &facts(), &provider, &warm(&model), &entries(), None)
            .await
            .unwrap();
        assert_eq!(provider.calls("compaction.ride").len(), 1, "rode twice");
    }
}

#[tokio::test(start_paused = true)]
async fn an_earlier_notice_spends_the_budget_but_not_the_owed_ride() {
    let (_dir, compaction) = compaction();
    let model = opus();
    let provider = Provider::default()
        .answer("compaction.setup", vec![json!({"answer": "ready"})])
        .answer("compaction.ride", vec![json!({"answer": "nothing"})]);
    compaction
        .keep_length_refusal("s1", Some(213_456))
        .await
        .unwrap();
    provider.notice_pending.store(true, Ordering::Relaxed);
    compaction
        .before_step("s1", &facts(), &provider, &warm(&model), &entries(), None)
        .await
        .unwrap();
    assert!(provider.calls("compaction.ride").is_empty());

    provider.notice_pending.store(false, Ordering::Relaxed);
    for _ in 0..2 {
        compaction
            .before_step("s1", &facts(), &provider, &warm(&model), &entries(), None)
            .await
            .unwrap();
    }
    let rides = provider.calls("compaction.ride");
    assert_eq!(
        rides.len(),
        1,
        "the unsent ride is still owed; a Nothing reply spends it"
    );
    assert_eq!(rides[0]["causes"], json!(["over_limit"]));
    assert_eq!(rides[0]["request_tokens"], 213_456);
}

#[tokio::test(start_paused = true)]
async fn an_unknown_media_capability_recovers_without_restarting_either_module() {
    let mut facts = facts();
    facts.media = Some(serde_json::from_value(json!({"count":{"max":1}})).unwrap());
    for unknown in [true, false] {
        let (_dir, compaction) = compaction();
        let provider = Provider::default()
            .answer("compaction.setup", vec![json!({"answer":"ready"})])
            .answer("compaction.ride", vec![json!({"answer":"nothing"})]);
        *provider.media_declaration.lock().unwrap() = Some(if unknown {
            Err("catalog unavailable".into())
        } else {
            Ok(false)
        });
        assert_eq!(
            compaction
                .setup("s1", &facts, &provider, &entries(), 1)
                .await
                .unwrap(),
            super::SetupOutcome::Ready
        );
        assert!(provider.calls("compaction.setup")[0]["rules"]
            .get("media")
            .is_none());

        *provider.media_declaration.lock().unwrap() = Some(Ok(true));
        for elapsed in [0, 60] {
            tokio::time::advance(Duration::from_secs(elapsed)).await;
            if compaction.may_ride_for_media("s1", &facts).unwrap() {
                let over =
                    serde_json::from_value(json!([{"limit":"count", "value":1, "actual":2}]))
                        .unwrap();
                compaction
                    .media_ride("s1", &facts, &provider, &entries(), over, 1_000)
                    .await
                    .unwrap();
            }
            let recovered = elapsed == 60 && unknown;
            assert_eq!(
                provider.calls("compaction.setup").len(),
                if recovered { 2 } else { 1 }
            );
            let rides = provider.calls("compaction.ride");
            assert_eq!(rides.len(), usize::from(recovered));
            if recovered {
                assert_eq!(
                    provider.calls("compaction.setup")[1]["rules"]["media"],
                    json!({"count":{"max":1}})
                );
                assert_eq!(rides[0]["causes"], json!(["media_over_limit"]));
            }
        }
    }
}

/// A view the ride on a kept length refusal brings applies to that step, and the refusal
/// is no longer kept: the provider has answered it.
#[tokio::test]
async fn a_view_applied_after_a_length_refusal_clears_it() {
    let model = opus();
    let (_dir, compaction) = compaction();
    let provider = Provider::default()
        .answer("compaction.setup", vec![json!({"answer": "ready"})])
        .answer(
            "compaction.ride",
            vec![json!({"answer": "view", "view": drop_first_question(2)})],
        );
    compaction
        .keep_length_refusal("s1", Some(213_456))
        .await
        .unwrap();
    let plan = compaction
        .before_step("s1", &facts(), &provider, &warm(&model), &entries(), None)
        .await
        .unwrap();
    assert_eq!(plan.view_version, Some(2));
    assert_eq!(compaction.load("s1").unwrap().setup.length_refusal, None);
    assert!(!compaction.refusal_rides("s1").unwrap());
}

/// A view that cuts through message `through`.
fn cutting(version: u64, through: &str) -> View {
    View::seal(
        version,
        vec![Edit::new(
            version,
            EditOp::Cut {
                through: through.into(),
            },
        )],
    )
}

/// Session `s1`'s stored views after a move whose cut goes through `a1`, with the move's
/// view applied.
fn moved_through_a1(compaction: &Compaction) {
    store_views(
        compaction,
        crate::neutral::views::Views {
            applied: Some(cutting(1, "a1")),
            moved: Some(crate::neutral::views::Moved {
                through: "a1".into(),
                checkpoint: 100,
            }),
            ..Default::default()
        },
    );
}

/// Rule MV7 through the session: on a moved session a ride's view with no cut, or with a
/// cut before the move's, is refused, the step renders with the view in force, and the
/// next notice tells the provider why; `session.apply_view` answers the refusal itself.
/// The refusal is `cut_before_move`, naming the move's cut.
#[tokio::test]
async fn a_moved_session_refuses_a_ride_view_or_a_handed_view_that_cuts_before_its_move() {
    let model = opus();
    let mut riding = warm(&model);
    riding.previous_surface = Some("older");
    let refusal = json!({"code": "cut_before_move", "moved_through": "a1"});
    for build in [dropping as fn(u64, &str) -> View, cutting] {
        let view = build(2, "u1");
        let (_dir, compaction) = compaction();
        moved_through_a1(&compaction);
        let provider = Provider::default()
            .answer("compaction.setup", vec![json!({"answer": "ready"})])
            .answer("compaction.notice", vec![json!({"answer": "received"})])
            .answer(
                "compaction.ride",
                vec![json!({"answer": "view", "view": view.clone()})],
            );
        assert_eq!(
            step_over(&compaction, &provider, &riding, &entries()).await,
            Some(1),
            "the view in force stays: {view:?}"
        );
        let notice = notice_of(&compaction, &provider, &entries()).await;
        let events = notice["events"].as_array().unwrap();
        assert!(
            events
                .iter()
                .any(|event| event["event"] == "view_refused" && event["refusal"] == refusal),
            "{notice}"
        );

        let next = build(3, "u1");
        let answer = compaction
            .serve(
                "s1",
                &facts(),
                "magic-context",
                "session.apply_view",
                json!({"view": next}),
                &entries(),
                None,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            answer,
            json!({"answer": "refused", "refusal": refusal}),
            "{view:?}"
        );
    }
}

/// A marker is written only at a cut a view in force still has. The host's compaction may
/// run long after the marker was asked for; when the view that marker was asked for has
/// been dropped since, the marker is stale, the host writes none, and once forgotten the
/// next notice asks for a marker at the cut applied by then, under a new id.
#[tokio::test]
async fn a_marker_whose_view_was_dropped_is_not_written_and_is_asked_for_again() {
    use super::MarkerWrite;
    let (_dir, compaction) = compaction();
    let entries = entries();
    assert_eq!(compaction.marker_to_write("s1").unwrap(), MarkerWrite::None);
    store_views(
        &compaction,
        crate::neutral::views::Views {
            applied: Some(cutting(1, "a1")),
            ..Default::default()
        },
    );
    let asked = compaction
        .marker_due(
            "s1",
            &[],
            &[],
            &entries,
            None,
            1_000,
            || "first".into(),
            |_, _| None,
        )
        .await
        .unwrap()
        .expect("a marker is due at the applied cut");
    assert_eq!(
        compaction.marker_to_write("s1").unwrap(),
        MarkerWrite::Write(asked.clone())
    );

    // The view is dropped before the host runs its compaction.
    let mut stored = compaction.load("s1").unwrap();
    Arc::make_mut(&mut stored.views).take_applied();
    compaction.save("s1", &mut stored).unwrap();
    assert_eq!(
        compaction.marker_to_write("s1").unwrap(),
        MarkerWrite::Stale(asked.clone())
    );
    compaction.forget_marker("s1", "first").await.unwrap();
    assert_eq!(compaction.marker_to_write("s1").unwrap(), MarkerWrite::None);

    // The provider's next view cuts again: a new marker is asked for at once.
    hand_over(&compaction, cutting(2, "a1"), &entries).await;
    let mut stored = compaction.load("s1").unwrap();
    Arc::make_mut(&mut stored.views).at_step_boundary(
        &entries,
        None,
        &facts().rules(),
        cortexkit_compaction_view::rules::Floor::none(),
    );
    compaction.save("s1", &mut stored).unwrap();
    let again = compaction
        .marker_due(
            "s1",
            &[],
            &[],
            &entries,
            None,
            2_000,
            || "second".into(),
            |_, _| None,
        )
        .await
        .unwrap()
        .expect("a marker is asked for again");
    assert_eq!((again.id.as_str(), again.version), ("second", 2));
}

/// A marker the host started and ended unwritten (a server stop interrupted it) keeps its
/// id in the host, which refuses a second marker under that id: the runner asks again at
/// once under a new id, without waiting out the retry interval.
#[tokio::test]
async fn a_marker_the_host_failed_is_asked_for_again_under_a_new_id() {
    let (_dir, compaction) = compaction();
    let entries = entries();
    store_views(
        &compaction,
        crate::neutral::views::Views {
            applied: Some(cutting(1, "a1")),
            ..Default::default()
        },
    );
    let asked = |failed: Vec<String>, at: u64, id: &'static str| {
        let compaction = &compaction;
        let entries = &entries;
        async move {
            compaction
                .marker_due(
                    "s1",
                    &[],
                    &failed,
                    entries,
                    None,
                    at,
                    || id.into(),
                    |_, _| None,
                )
                .await
                .unwrap()
        }
    };
    let first = asked(vec![], 1_000, "first")
        .await
        .expect("a marker is due");
    assert_eq!(first.id, "first");
    // Still awaited, and not failed: not asked again before the retry interval.
    assert_eq!(asked(vec![], 2_000, "unused").await, None);
    // The host shows it failed: asked again at once, under a new id.
    let again = asked(vec!["first".into()], 3_000, "second")
        .await
        .expect("a failed marker is asked for again");
    assert_eq!((again.id.as_str(), again.version), ("second", 1));
    assert_eq!(
        compaction.marker_to_write("s1").unwrap(),
        super::MarkerWrite::Write(again)
    );
    // The failed id stays in the host's transcript; the new one isn't asked for again
    // before its own retry interval.
    assert_eq!(asked(vec!["first".into()], 4_000, "third").await, None);
}

/// A marker the host already holds for the applied view's cut and checkpoint (one a move
/// script wrote for a moved session) is recorded as the view's marker, written, and
/// reported once: the host is never asked for a second marker at the same cut. A marker
/// for another cut or checkpoint doesn't count, and one is asked for as before.
#[tokio::test]
async fn a_marker_already_standing_for_the_cut_is_taken_and_none_is_asked_for() {
    let (_dir, compaction) = compaction();
    let entries = entries();
    store_views(
        &compaction,
        crate::neutral::views::Views {
            applied: Some(cutting(1, "a1")),
            ..Default::default()
        },
    );
    let mut looked_for = None;
    let due = compaction
        .marker_due(
            "s1",
            &[],
            &[],
            &entries,
            None,
            1_000,
            || panic!("no new marker"),
            |through, checkpoint| {
                looked_for = Some((through.to_owned(), checkpoint));
                Some("script".into())
            },
        )
        .await
        .unwrap();
    assert_eq!(due, None, "a standing marker is never asked for again");
    let (through, checkpoint) = looked_for.expect("the host is asked about the applied cut");
    assert_eq!(through, "a1");
    let stored = compaction.load("s1").unwrap();
    let marker = stored
        .views
        .marker
        .clone()
        .expect("the standing marker is recorded");
    assert_eq!(
        (
            marker.id.as_str(),
            marker.through.as_str(),
            marker.checkpoint,
            marker.written
        ),
        ("script", "a1", checkpoint, true)
    );
    assert_eq!(compaction.awaited_marker("s1").unwrap(), None);
    assert_eq!(
        stored.outbox.events,
        vec![cortexkit_role_compaction::notice::Event::MarkerWritten { version: 1 }],
        "the provider is told the cut has its marker, once"
    );
    // Later notices find the marker written and ask for nothing, whatever the host lists.
    let again = compaction
        .marker_due(
            "s1",
            &[],
            &[],
            &entries,
            None,
            2_000,
            || panic!("no new marker"),
            |_, _| None,
        )
        .await
        .unwrap();
    assert_eq!(again, None);
    assert_eq!(compaction.load("s1").unwrap().outbox.events.len(), 1);

    // Without a standing marker for the cut, one is asked for as before.
    let (_other_dir, fresh) = self::compaction();
    store_views(
        &fresh,
        crate::neutral::views::Views {
            applied: Some(cutting(1, "a1")),
            ..Default::default()
        },
    );
    let asked = fresh
        .marker_due(
            "s1",
            &[],
            &[],
            &entries,
            None,
            1_000,
            || "first".into(),
            |_, _| None,
        )
        .await
        .unwrap()
        .expect("a marker is due when none stands for the cut");
    assert_eq!((asked.id.as_str(), asked.written), ("first", false));
}

/// No marker is asked for, or moved, to a cut before a moved session's own: such a cut
/// has no checkpoint the numbers after the move's cut follow. A view cutting there can
/// only be in force from a build before rule MV7.
#[tokio::test]
async fn no_marker_is_asked_for_at_a_cut_before_a_moved_sessions_own() {
    let (_dir, compaction) = compaction();
    let entries = entries();
    let moved = crate::neutral::views::Moved {
        through: "a1".into(),
        checkpoint: 100,
    };
    store_views(
        &compaction,
        crate::neutral::views::Views {
            applied: Some(cutting(2, "u1")),
            moved: Some(moved.clone()),
            ..Default::default()
        },
    );
    assert_eq!(
        compaction
            .marker_due(
                "s1",
                &[],
                &[],
                &entries,
                None,
                1_000,
                || "early".into(),
                |_, _| None
            )
            .await
            .unwrap(),
        None
    );
    // A marker awaited at the move's cut isn't moved to the earlier cut either.
    let awaited = crate::neutral::views::Marker {
        version: 1,
        through: "a1".into(),
        id: "at-move".into(),
        checkpoint: 100,
        asked_at_ms: 1_000,
        written: false,
    };
    store_views(
        &compaction,
        crate::neutral::views::Views {
            applied: Some(cutting(2, "u1")),
            moved: Some(moved),
            marker: Some(awaited.clone()),
            ..Default::default()
        },
    );
    compaction
        .marker_due(
            "s1",
            &[],
            &[],
            &entries,
            None,
            2_000,
            || "early".into(),
            |_, _| None,
        )
        .await
        .unwrap();
    assert_eq!(compaction.awaited_marker("s1").unwrap(), Some(awaited));
}

/// The log line of a ride names which plan its estimate came from, and the view that plan
/// was made under: the whole transcript under the applied view, then the same transcript
/// planned again after the window's plan failed, where the view no longer plans.
#[tokio::test]
async fn a_rides_log_line_names_the_plan_and_view_of_its_estimate() {
    let (lines, _guard) = crate::logging::tests::Lines::of(&[
        "asked the compaction provider for a view before a step",
    ]);
    let (_dir, compaction) = compaction();
    let provider = Provider::default()
        .answer("compaction.setup", vec![json!({"answer": "ready"})])
        .answer("compaction.ride", vec![json!({"answer": "nothing"})]);
    let model = opus();
    let mut riding = warm(&model);
    riding.previous_surface = Some("older");
    hand_over(&compaction, drop_first_question(1), &entries()).await;
    step_over(&compaction, &provider, &riding, &entries()).await;
    // A view naming a message the transcript no longer holds doesn't plan.
    store_views(
        &compaction,
        crate::neutral::views::Views {
            applied: Some(dropping(2, "reverted")),
            ..Default::default()
        },
    );
    riding.replanned = true;
    step_over(&compaction, &provider, &riding, &entries()).await;
    let logged = lines.taken();
    let fields: Vec<(&str, &str)> = logged
        .iter()
        .map(|line| {
            (
                line.fields["pass"].as_str(),
                line.fields["estimate_view"].as_str(),
            )
        })
        .collect();
    assert_eq!(
        fields,
        [
            ("whole transcript", "Some(1)"),
            ("whole transcript, after the window's plan failed", "None"),
        ]
    );
}

/// A view that puts a summary first and drops reply `a{dropped}`, if any.
fn summarised_dropping(version: u64, dropped: Option<u64>) -> View {
    use cortexkit_role_compaction::read::Role;
    use cortexkit_role_compaction::view::{InsertAt, InsertedMessage};
    let mut edits = vec![Edit::new(
        version,
        EditOp::Insert {
            at: InsertAt::Start,
            message: InsertedMessage::new("head", Role::User, vec!["summary".into()]),
        },
    )];
    edits.extend(dropped.map(|n| {
        Edit::new(
            version,
            EditOp::Drop {
                mid: format!("a{n}"),
                part: None,
            },
        )
    }));
    View::seal(version, edits)
}

/// The history change the step after handing `view` over reports, on a session whose
/// applied view is `summarised(1)`.
async fn change_after(view: View) -> Option<super::HistoryChange> {
    let (_dir, compaction) = compaction();
    let provider = Provider::default().answer("compaction.setup", vec![json!({"answer": "ready"})]);
    let model = opus();
    let entries = measured(30);
    hand_over(&compaction, summarised_dropping(1, None), &entries).await;
    let first = compaction
        .before_step("s1", &facts(), &provider, &warm(&model), &entries, None)
        .await
        .unwrap();
    assert_eq!(first.view_version, Some(1));
    hand_over(&compaction, view, &entries).await;
    let plan = compaction
        .before_step("s1", &facts(), &provider, &warm(&model), &entries, None)
        .await
        .unwrap();
    assert_eq!(plan.view_version, Some(2));
    plan.history
}

#[tokio::test]
async fn a_step_whose_view_stays_reports_no_history_change() {
    let (_dir, compaction) = compaction();
    let provider = Provider::default().answer("compaction.setup", vec![json!({"answer": "ready"})]);
    let model = opus();
    let entries = measured(3);
    hand_over(&compaction, summarised(1), &entries).await;
    let applied = compaction
        .before_step("s1", &facts(), &provider, &warm(&model), &entries, None)
        .await
        .unwrap();
    assert!(
        applied.history.is_some(),
        "the first view changes the history"
    );
    let stayed = compaction
        .before_step("s1", &facts(), &provider, &warm(&model), &entries, None)
        .await
        .unwrap();
    assert_eq!(stayed.history, None, "an unchanged view only appends");
}

#[tokio::test]
async fn a_new_view_that_changes_the_first_message_changes_the_history_from_it() {
    // Version 2 drops the summary version 1 put first: the request's first message differs.
    let change = change_after(View::seal(
        2,
        vec![Edit::new(
            2,
            EditOp::Drop {
                mid: "u1".into(),
                part: None,
            },
        )],
    ))
    .await
    .unwrap();
    assert!(change.from_first);
}

#[tokio::test]
async fn a_new_view_counts_the_plan_items_after_its_first_change() {
    // 32 items under version 1: the summary, `u1` and `a1` to `a30`. Dropping `a10`
    // leaves `a11` to `a30` after the change; dropping `a11`, `a12` to `a30`.
    let twenty = change_after(summarised_dropping(2, Some(10)))
        .await
        .unwrap();
    assert!(!twenty.from_first);
    assert_eq!(twenty.items_after, 20);
    assert_eq!(
        twenty.first_ordinal,
        Some(12),
        "`a11` follows `u1` at ordinal 1"
    );
    let nineteen = change_after(summarised_dropping(2, Some(11)))
        .await
        .unwrap();
    assert_eq!(nineteen.items_after, 19);
    use crate::runner::plan_notes::{rides, Markers};
    assert!(rides(&twenty, Markers::Lookback));
    assert!(!rides(&nineteen, Markers::Lookback));
    assert!(
        !rides(&twenty, Markers::Unseen),
        "markers the runner can't see may keep a prefix"
    );
}
