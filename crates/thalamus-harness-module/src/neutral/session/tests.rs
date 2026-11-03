use std::collections::VecDeque;
use std::sync::Mutex;
use std::time::Duration;

use async_trait::async_trait;
use cortexkit_compaction_view::render::PlanItem;
use cortexkit_role_compaction::read::Entry;
use cortexkit_role_compaction::setup::ModelRef;
use cortexkit_role_compaction::view::{Edit, EditOp, View};
use serde_json::{json, Value};

use super::{Compaction, Facts};
use crate::neutral::provider::{CallError, Route};
use crate::neutral::rides::Before;
use crate::neutral::store::CompactionStore;
use crate::neutral::{number, opencode1, Known};

/// A route that answers each method from its own queue, repeating the last answer, and
/// records every call in order.
#[derive(Default)]
struct Provider {
    answers: Mutex<Vec<(&'static str, VecDeque<Value>)>>,
    calls: Mutex<Vec<Value>>,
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
        json!({"info": {"id": "u1", "role": "user", "time": {"created": 1}},
               "parts": [{"id": "q1", "type": "text", "text": "hello"}]}),
        json!({"info": {"id": "a1", "role": "assistant", "time": {"created": 2}, "finish": "stop"},
               "parts": [{"id": "r1", "type": "text", "text": "hi"}]}),
        json!({"info": {"id": "u2", "role": "user", "time": {"created": 3}},
               "parts": [{"id": "q2", "type": "text", "text": "again"}]}),
    ];
    let mut entries = opencode1::entries(&messages, 1, &Known::default()).unwrap();
    number(0, &mut entries);
    entries
}

fn opus() -> ModelRef {
    ModelRef::new("anthropic", "claude-opus-5-5")
}

fn facts() -> Facts {
    Facts {
        provider: "magic-context".into(),
        preset: "head".into(),
        model: opus(),
        context_window: 200_000,
        output_reserve: 32_000,
    }
}

/// A warm request that fits: no ride.
fn warm(model: &ModelRef) -> Before<'_> {
    Before {
        now_ms: 600_000,
        last_sent_ms: Some(599_000),
        cache_ttl_ms: 300_000,
        model,
        previous_model: Some(model),
        surface: "s",
        previous_surface: Some("s"),
        account_changed: false,
        request_tokens: 1_000,
        usable_tokens: 168_000,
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

#[tokio::test]
async fn setup_comes_before_the_first_step_and_a_write_then_sends_its_notice() {
    let (_dir, compaction) = compaction();
    let provider = Provider::default()
        .answer("compaction.setup", vec![json!({"answer": "ready"})])
        .answer("compaction.notice", vec![json!({"answer": "received"})]);
    let model = opus();
    let plan = compaction
        .before_step("s1", &facts(), &provider, &warm(&model), &entries(), 0)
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
    assert_eq!(notices[0]["newest"]["mid"], "u2");
    assert_eq!(notices[0]["entries"].as_array().unwrap().len(), 3);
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
    before.request_tokens = 170_000;
    let plan = compaction
        .before_step("s1", &facts(), &provider, &before, &entries(), 0)
        .await
        .unwrap();
    let rides = provider.calls("compaction.ride");
    assert_eq!(rides.len(), 1);
    assert_eq!(rides[0]["causes"], json!(["over_limit"]));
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
            "session.apply_view",
            json!({"view": drop_first_question(3)}),
            || Ok(entries()),
        )
        .await
        .unwrap();
    assert_eq!(answer, json!({"answer": "accepted"}));
    let plan = compaction
        .before_step("s1", &facts(), &provider, &warm(&model), &entries(), 0)
        .await
        .unwrap();
    assert_eq!(plan.view_version, Some(3));
    assert_eq!(mids(&plan), ["a1", "u2"]);
}

#[tokio::test]
async fn a_provider_that_lost_the_session_gets_setup_again_and_the_whole_transcript() {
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
        .before_step("s1", &facts(), &provider, &warm(&model), &entries(), 0)
        .await
        .unwrap();
    compaction
        .wrote("s1", &facts(), &provider, &entries(), None, 600_100)
        .await
        .unwrap();
    compaction
        .wrote("s1", &facts(), &provider, &entries(), None, 600_200)
        .await
        .unwrap();
    assert_eq!(
        provider.calls("compaction.setup").len(),
        2,
        "setup again after setup_required"
    );
    let notices = provider.calls("compaction.notice");
    assert_eq!(notices.len(), 3);
    assert_eq!(
        notices[2]["entries"].as_array().unwrap().len(),
        3,
        "after a new Setup the provider is told the whole transcript again"
    );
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
        let _ = stored
            .outbox
            .next(&entries(), None, super::Facts::conditions(&facts()));
        assert!(stored.outbox.in_flight);
        store.save("s1", &stored).unwrap();
    }
    let (store, _ledger) = crate::tests::open(&path);
    let compaction = Compaction::new(CompactionStore::open(store).unwrap());
    let provider =
        Provider::default().answer("compaction.notice", vec![json!({"answer": "received"})]);
    compaction
        .wrote("s1", &facts(), &provider, &entries(), None, 1)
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
    compaction.rendered("s1", 1_000, None).await.unwrap();
    let mut before = warm(&model);
    before.request_tokens = 170_000;
    compaction
        .before_step("s1", &facts(), &provider, &before, &entries(), 0)
        .await
        .unwrap();
    compaction.rendered("s1", 2_000, None).await.unwrap();
    let replies = vec![
        ("before".to_owned(), 500),
        ("unviewed".to_owned(), 1_500),
        ("viewed".to_owned(), 2_500),
    ];
    let attributed = compaction.generated_under("s1", &replies).await.unwrap();
    assert_eq!(attributed.len(), 1, "{attributed:?}");
    assert_eq!(attributed["viewed"].version, 2);

    for at in 0..super::RENDERED_KEPT as u64 {
        compaction.rendered("s1", 3_000 + at, None).await.unwrap();
    }
    let attributed = compaction.generated_under("s1", &replies).await.unwrap();
    assert_eq!(attributed["viewed"].version, 2, "an attribution is kept");
    assert!(!attributed.contains_key("unviewed"));
}
