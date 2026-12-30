//! A host's report that it couldn't render a view, as the session's compaction state
//! keeps it: the fallback and the provider's report are stored in one write, the report
//! goes out once per state the fallback reaches and only to a provider that declared
//! `compaction-render-failed/v1`, and a restart neither loses nor repeats it.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::neutral::reply_text::PLAN_VERSION;
use async_trait::async_trait;
use cortexkit_role_compaction::read::Entry;
use cortexkit_role_compaction::setup::ModelRef;
use cortexkit_role_compaction::view::{Edit, EditOp, View};
use serde_json::{json, Value};

use super::{Compaction, Facts};
use crate::neutral::provider::{CallError, Route};
use crate::neutral::store::{CompactionStore, Stored};
use crate::neutral::views::{FailedAt, RenderFallback, Views};
use crate::neutral::{number, opencode2, Known};

/// A provider that answers Setup `ready` and every notice `received`, declares
/// `compaction-render-failed/v1` when `declares`, and keeps every call.
struct Provider {
    declares: bool,
    calls: Mutex<Vec<Value>>,
}

impl Provider {
    fn new(declares: bool) -> Self {
        Self {
            declares,
            calls: Mutex::default(),
        }
    }

    fn notices(&self) -> Vec<Value> {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| call["method"] == "compaction.notice")
            .cloned()
            .collect()
    }

    /// Every `view_refused` event the provider was sent, oldest first.
    fn reports(&self) -> Vec<Value> {
        self.notices()
            .iter()
            .flat_map(|notice| {
                notice["params"]["events"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default()
            })
            .filter(|event| event["event"] == "view_refused")
            .collect()
    }
}

#[async_trait]
impl Route for Provider {
    async fn provides(&self, capability: &str) -> Result<bool, String> {
        Ok(self.declares
            && capability == cortexkit_role_compaction::COMPACTION_RENDER_FAILED_PROVIDES)
    }

    async fn call(&self, body: Vec<u8>, _: Duration) -> Result<Vec<u8>, CallError> {
        let call: Value = serde_json::from_slice(&body).unwrap();
        self.calls.lock().unwrap().push(call.clone());
        let answer = match call["method"].as_str() {
            Some("compaction.setup") => json!({"answer": "ready"}),
            Some("compaction.notice") => json!({"answer": "received"}),
            _ => return Err(CallError::Failed("no answer".into())),
        };
        Ok(serde_json::to_vec(&answer).unwrap())
    }
}

fn facts() -> Facts {
    Facts {
        harness: crate::runner::host::OPENCODE2.into(),
        child_sessions_available: true,
        provider: "magic-context".into(),
        preset: "head".into(),
        model: ModelRef::new("example-provider", "example-model").with_variant("standard"),
        preserved_reasoning: None,
        media: None,
        context_window: 32_768,
        output_reserve: 4_096,
        surface: None,
        notes_tokens: None,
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

/// A question, a reply that read a file (tool part `1` of `message-b`), and thanks.
fn entries() -> Vec<Entry> {
    let messages = vec![
        json!({"id": "message-a", "type": "user", "time": {"created": 1}, "text": "read it"}),
        json!({"id": "message-b", "type": "assistant", "time": {"created": 2},
               "content": [
                   {"type": "text", "text": "reading"},
                   {"type": "tool", "id": "call-1", "name": "read", "state": {
                       "status": "completed", "input": {"path": "a"},
                       "content": [{"type": "text", "text": "file body"}]}}]}),
        json!({"id": "message-c", "type": "user", "time": {"created": 3}, "text": "thanks"}),
    ];
    let mut entries = opencode2::entries(&messages, 1, &Known::default()).unwrap();
    number(0, &mut entries);
    entries
}

/// View 7: the read's output replaced, and the question.
fn view() -> View {
    View::seal(7, edits())
}

fn edits() -> Vec<Edit> {
    let entries = entries();
    let replace = |mid: &str, index: usize, part: &str, field: &str| {
        Edit::new(
            7,
            EditOp::Replace {
                mid: mid.into(),
                part: part.into(),
                field: field.into(),
                value: json!("[replaced]"),
                expect: entries[index]
                    .parts
                    .iter()
                    .find(|p| p.id == part)
                    .unwrap()
                    .digest
                    .clone(),
            },
        )
    };
    vec![
        replace("message-b", 1, "1", "output"),
        replace("message-a", 0, "text", "text"),
    ]
}

/// A store holding session `s1`, set up with a provider that declared
/// `compaction-render-failed/v1` when `declared`, and view 7 applied.
fn store(declared: bool) -> (tempfile::TempDir, Arc<cortexkit_store::SqliteStore>) {
    let dir = tempfile::tempdir().unwrap();
    let (store, _ledger) = crate::tests::open(&dir.path().join("store.db"));
    let mut stored = Stored {
        views: Arc::new(Views {
            applied: Some(view()),
            plan_version: Some(PLAN_VERSION),
            ..Default::default()
        }),
        ..Default::default()
    };
    stored.setup.ready = true;
    stored.setup.render_failed = declared;
    CompactionStore::open(store.clone())
        .unwrap()
        .put("s1", &stored)
        .unwrap();
    (dir, store)
}

/// A module start over `store`, with `s1` counted as set up by it.
fn start(store: &Arc<cortexkit_store::SqliteStore>) -> Compaction {
    let compaction = Compaction::new(CompactionStore::open(store.clone()).unwrap());
    compaction.count_set_up_for_test("s1");
    compaction
}

fn part(field: &str) -> FailedAt {
    FailedAt {
        mid: Some("message-b".into()),
        part: Some("1".into()),
        field: Some(field.into()),
    }
}

fn message(mid: &str) -> FailedAt {
    FailedAt {
        mid: Some(mid.into()),
        ..Default::default()
    }
}

async fn failed(compaction: &Compaction, version: u64, at: &FailedAt) -> bool {
    compaction
        .render_failed("s1", &facts(), version, at, &entries(), None)
        .await
        .unwrap()
}

/// A write of the session: the notices it owes go out.
async fn wrote(compaction: &Compaction, provider: &Provider) {
    compaction
        .wrote("s1", &facts(), provider, &entries(), None, 600_000)
        .await
        .unwrap();
}

fn refusal(report: &Value) -> Value {
    assert_eq!(report["version"], 7, "{report}");
    report["refusal"].clone()
}

/// Skip, then no view: two moves, two reports, each in the shape of what is served from
/// then on, each sent once however often the session writes; a third failure moves
/// nothing and owes nothing.
#[tokio::test]
async fn each_state_the_fallback_reaches_is_reported_once() {
    let (_dir, store) = store(true);
    let compaction = start(&store);
    let provider = Provider::new(true);
    // The provider holds the session's entries before any report.
    wrote(&compaction, &provider).await;
    assert!(provider.reports().is_empty());

    assert!(failed(&compaction, 7, &part("attachments")).await);
    wrote(&compaction, &provider).await;
    wrote(&compaction, &provider).await;
    let reports = provider.reports();
    assert_eq!(reports.len(), 1, "{reports:?}");
    assert_eq!(
        refusal(&reports[0]),
        json!({"code": "render_failed", "mid": "message-b", "part": "1", "field": "attachments"})
    );

    assert!(failed(&compaction, 7, &message("message-c")).await);
    wrote(&compaction, &provider).await;
    wrote(&compaction, &provider).await;
    let reports = provider.reports();
    assert_eq!(reports.len(), 2, "{reports:?}");
    assert_eq!(
        refusal(&reports[1]),
        json!({"code": "render_failed", "mid": "message-c"}),
        "no view is served: the message alone, never a part"
    );

    assert!(!failed(&compaction, 7, &FailedAt::default()).await);
    wrote(&compaction, &provider).await;
    assert_eq!(provider.reports().len(), 2, "there is no third report");
    assert_eq!(
        compaction.views("s1").unwrap().fallback(),
        Some(&RenderFallback::NoView { version: 7 })
    );
}

/// The fallback and the report it owes are written together: a module that stops before
/// the notice goes out sends it after its start, once, and a module that stops after the
/// provider received it never sends it again.
#[tokio::test]
async fn a_restart_neither_loses_nor_repeats_a_report() {
    let (_dir, store) = store(true);
    let provider = Provider::new(true);
    let first = start(&store);
    wrote(&first, &provider).await;
    assert!(failed(&first, 7, &part("output")).await);
    drop(first);

    let second = start(&store);
    assert_eq!(
        second.views_with_skipped_edits(),
        1,
        "a start counts the skip from the stored views"
    );
    assert!(matches!(
        second.views("s1").unwrap().fallback(),
        Some(RenderFallback::Skip { .. })
    ));
    wrote(&second, &provider).await;
    assert_eq!(provider.reports().len(), 1);
    drop(second);

    let third = start(&store);
    wrote(&third, &provider).await;
    assert_eq!(provider.reports().len(), 1, "a restart repeats no report");
    assert!(matches!(
        third.views("s1").unwrap().fallback(),
        Some(RenderFallback::Skip { .. })
    ));
}

/// A start counts, from the stored views, the sessions whose applied view skips one part:
/// not one whose skip names an older version, nor one rendering no view.
#[test]
fn a_start_counts_only_skips_of_the_applied_version() {
    let (_dir, store) = store(true);
    let put = |session: &str, applied: u64, fallback: RenderFallback| {
        let stored = Stored {
            views: Arc::new(Views {
                applied: Some(View::seal(applied, Vec::new())),
                render_fallback: Some(fallback),
                ..Default::default()
            }),
            ..Default::default()
        };
        CompactionStore::open(store.clone())
            .unwrap()
            .put(session, &stored)
            .unwrap();
    };
    let skip = |version: u64| RenderFallback::Skip {
        version,
        mid: "message-b".into(),
        part: "1".into(),
    };
    put("skipping", 7, skip(7));
    put("stale", 8, skip(7));
    put("no-view", 7, RenderFallback::NoView { version: 7 });
    let opened = CompactionStore::open(store.clone()).unwrap();
    assert_eq!(opened.views_with_skipped_edits(), 1);
}

/// A provider that didn't declare `compaction-render-failed/v1` is never told, but its
/// session gets the same fallback. One that declared it when the host failed but not at
/// the Setup since isn't told either.
#[tokio::test]
async fn a_provider_that_did_not_declare_is_never_told() {
    let (_dir, store) = store(false);
    let compaction = start(&store);
    let provider = Provider::new(false);
    wrote(&compaction, &provider).await;
    assert!(failed(&compaction, 7, &part("output")).await);
    wrote(&compaction, &provider).await;
    assert!(provider.reports().is_empty());
    assert!(matches!(
        compaction.views("s1").unwrap().fallback(),
        Some(RenderFallback::Skip { .. })
    ));
    assert!(failed(&compaction, 7, &FailedAt::default()).await);
    wrote(&compaction, &provider).await;
    assert!(provider.reports().is_empty());

    let (_dir, store) = store_declared_then_withdrawn().await;
    let compaction = start(&store);
    wrote(&compaction, &provider).await;
    assert!(provider.reports().is_empty(), "{:?}", provider.reports());
}

/// A report owed to a provider that declared the capability, whose latest Setup then
/// didn't declare it.
async fn store_declared_then_withdrawn() -> (tempfile::TempDir, Arc<cortexkit_store::SqliteStore>) {
    let (dir, store) = store(true);
    let compaction = start(&store);
    assert!(failed(&compaction, 7, &part("output")).await);
    let mut stored = compaction.store.load("s1").unwrap();
    assert_eq!(stored.outbox.events.len(), 1, "the report is owed");
    stored.setup.render_failed = false;
    compaction.store.put("s1", &stored).unwrap();
    (dir, store)
}

/// Setup records whether the provider declared `compaction-render-failed/v1`, each time.
#[tokio::test]
async fn setup_reads_the_declaration() {
    for declares in [true, false] {
        let (_dir, store) = store(!declares);
        let compaction = start(&store);
        compaction
            .setup("s1", &facts(), &Provider::new(declares), &entries(), 1)
            .await
            .unwrap();
        assert_eq!(
            compaction.store.load("s1").unwrap().setup.render_failed,
            declares
        );
    }
}

/// A step plans the applied view as its fallback says: whole, without the skipped part's
/// replaces, or with no view.
#[tokio::test]
async fn every_plan_of_the_version_renders_by_its_fallback() {
    let (_dir, store) = store(true);
    let compaction = start(&store);
    let entries = entries();
    let plan = |view: Option<&View>| {
        crate::neutral::plan::host_plan(&entries, view, PLAN_VERSION, None, &facts().rules(), None)
            .unwrap()
    };
    let whole = plan(Some(&view()));
    let step_facts = facts();
    let next = || compaction.next_plan("s1", &step_facts, &entries, None);
    assert_eq!(next().await.unwrap(), whole);
    assert!(failed(&compaction, 7, &part("output")).await);
    let skipped = plan(Some(&View::seal(7, edits().split_off(1))));
    assert_ne!(skipped, whole);
    assert_ne!(skipped, plan(None));
    assert_eq!(next().await.unwrap(), skipped);
    assert_eq!(
        compaction
            .applied_plan("s1", &step_facts, &entries, None)
            .await
            .unwrap()
            .0,
        skipped
    );
    assert!(failed(&compaction, 7, &FailedAt::default()).await);
    assert_eq!(next().await.unwrap(), plan(None));
}

/// The notices a host's failure leads to carry the compaction contract's own samples'
/// event, `notice-render-failed-{part,message,unlocated}-request.json` from
/// cortexkit-role-compaction 0.4.8's `test-vectors/compaction-v2/`, copied unchanged into
/// `vectors/` (their checksums are checked below): built by the runner's own outbox under
/// the samples' conditions, they equal the samples byte for byte once the samples' part id
/// stands in for this transcript's.
#[tokio::test]
async fn render_failed_notices_match_the_contracts_samples() {
    use cortexkit_role_compaction::notice::Event;
    use cortexkit_role_compaction::{ops, wire};
    let samples = [
        (
            include_str!("vectors/notice-render-failed-part-request.json"),
            "479033e5cf33c5038431d99c0ede99292cc8547e194c621cc3739bafd75f06b4",
            vec![part("attachments")],
        ),
        (
            include_str!("vectors/notice-render-failed-message-request.json"),
            "f9cfca3cca8cf9cbe0d4985fbf5ce6c446567b39b566ed673d9d8ae69d9ee097",
            vec![message("message-b")],
        ),
        (
            include_str!("vectors/notice-render-failed-unlocated-request.json"),
            "e1d87ed8b29883cb0a8fc03ec3f78d3eb2557a3c051bbaa57b276c37d5eadb3c",
            vec![part("output"), FailedAt::default()],
        ),
    ];
    for (sample, checksum, failures) in samples {
        use sha2::Digest;
        let digest: String = sha2::Sha256::digest(sample.as_bytes())
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        assert_eq!(digest, checksum, "the copied sample was changed");
        let (_dir, store) = store(true);
        let compaction = start(&store);
        for at in &failures {
            assert!(failed(&compaction, 7, at).await);
        }
        // The report owed for the state the failures ended in.
        let owed = compaction.store.load("s1").unwrap().outbox.events;
        let mut event = owed.last().cloned().expect("a report is owed");
        if let Event::ViewRefused {
            refusal:
                cortexkit_role_compaction::view::ViewRefusal::RenderFailed {
                    part: Some(part), ..
                },
            ..
        } = &mut event
        {
            *part = "part-b".into();
        }
        // The samples' conditions: a reply of 1,024 prompt tokens, under the example model.
        let measured = [
            json!({"id": "u1", "type": "user", "time": {"created": 1}, "text": "hello"}),
            json!({"id": "a1", "type": "assistant", "time": {"created": 2},
                   "tokens": {"input": 1_024, "output": 5, "cache": {"read": 0, "write": 0}},
                   "content": [{"type": "text", "text": "hi"}]}),
        ];
        let mut read = opencode2::entries(&measured, 1, &Known::default()).unwrap();
        number(0, &mut read);
        // No step of this runner rendered the reply's request: its reading names no view.
        let steps = super::prompt_view::RenderedSteps::default();
        let conditions = facts().notice_conditions(&read, None, &steps.of("s1"), false, false);
        let mut outbox = crate::neutral::notices::Outbox::default();
        outbox.seq = 4;
        outbox.event(event);
        let notice = outbox.next(&[], None, conditions, None, false).unwrap();
        let encoded: Value =
            serde_json::from_slice(&wire::encode(ops::COMPACTION_NOTICE, &notice)).unwrap();
        let expected: Value = serde_json::from_str(sample).unwrap();
        assert_eq!(encoded, expected);
    }
}

/// The notice bodies Magic Context receives for each report shape, and the answer of the
/// hosts' route, recorded in `test-vectors/render-failed-v1/` from the runner's own notice
/// pass. `THALAMUS_WRITE_RENDER_FAILED_SAMPLES=1` writes them; otherwise each file must
/// hold what the runner sends now.
#[tokio::test]
async fn the_recorded_samples_are_what_the_runner_sends() {
    let folder = std::path::Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../thalamus-harness-module"
    ))
    .join("test-vectors/render-failed-v1");
    let cases = [
        ("notice-skip-part.json", vec![part("attachments")]),
        (
            "notice-no-view-message.json",
            vec![part("output"), message("message-b")],
        ),
        ("notice-no-view-unlocated.json", vec![FailedAt::default()]),
    ];
    for (file, failures) in cases {
        let (_dir, store) = store(true);
        let compaction = start(&store);
        let provider = Provider::new(true);
        wrote(&compaction, &provider).await;
        for at in &failures {
            assert!(failed(&compaction, 7, at).await);
            wrote(&compaction, &provider).await;
        }
        let notice = provider.notices().last().cloned().unwrap();
        check_sample(&folder.join(file), &notice);
    }
}

/// `value` is the sample at `path`, or is written there when
/// `THALAMUS_WRITE_RENDER_FAILED_SAMPLES` is set.
pub(crate) fn check_sample(path: &std::path::Path, value: &Value) {
    let text = format!("{}\n", serde_json::to_string_pretty(value).unwrap());
    if std::env::var_os("THALAMUS_WRITE_RENDER_FAILED_SAMPLES").is_some() {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, &text).unwrap();
        return;
    }
    let recorded =
        std::fs::read_to_string(path).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    assert_eq!(recorded, text, "{} differs", path.display());
}
