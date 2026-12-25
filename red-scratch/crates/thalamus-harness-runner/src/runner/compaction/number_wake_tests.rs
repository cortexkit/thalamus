//! A read before the window that the fill of old part numbers can't serve in time is
//! refused as one to ask again (`transient`, cause `index_filling`), never answered from
//! the whole transcript, whichever read it is: a page far below the cut, a page from just
//! before it, the cut's own message. When the fill then completes, the session's provider
//! gets exactly one notice (the next `seq`, the session's newest entry, the same
//! conditions and applied view, no entries and no events), though nothing changed and the
//! outbox drops any other such notice; a second completion sends none.
//!
//! With `THALAMUS_RECORD_DIR` set (a folder relative to the repository's root), the test
//! writes the refused read's error body and the wake notice's request body there, as the
//! runner's serializer wrote them.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::Value;

use super::number_reads_tests::{after, base, far_session_with, mids, params, read};
use super::rig::{Rig, Shape};

/// The bodies of the compaction notices the runner sent, in order, as it wrote them.
pub(super) type Bodies = Arc<Mutex<Vec<Vec<u8>>>>;

/// The routes to a session's providers, keeping each notice's request body.
struct RecordingRoutes {
    inner: Arc<dyn crate::neutral::route::SessionRoutes>,
    notices: Bodies,
}

struct RecordingRoute {
    inner: Box<dyn crate::neutral::provider::Route>,
    notices: Bodies,
}

impl crate::neutral::route::SessionRoutes for RecordingRoutes {
    fn compaction(
        &self,
        provider: &str,
        harness: &str,
        session: &str,
        scope: crate::management::SessionScope,
    ) -> Box<dyn crate::neutral::provider::Route> {
        Box::new(RecordingRoute {
            inner: self.inner.compaction(provider, harness, session, scope),
            notices: self.notices.clone(),
        })
    }

    fn hooks(
        &self,
        provider: &str,
        harness: &str,
        session: &str,
        scope: crate::management::SessionScope,
    ) -> Box<dyn crate::neutral::provider::Route> {
        self.inner.hooks(provider, harness, session, scope)
    }
}

#[async_trait::async_trait]
impl crate::neutral::provider::Route for RecordingRoute {
    async fn call(
        &self,
        body: Vec<u8>,
        deadline: Duration,
    ) -> Result<Vec<u8>, crate::neutral::provider::CallError> {
        let call: Value = serde_json::from_slice(&body).unwrap();
        if call["method"] == "compaction.notice" {
            self.notices.lock().unwrap().push(body.clone());
        }
        self.inner.call(body, deadline).await
    }

    async fn provides(&self, capability: &str) -> Result<bool, String> {
        self.inner.provides(capability).await
    }
}

/// Keep the request body of every notice `rig`'s runner sends, and have its provider
/// declare statement order, so each notice carries an epoch and a stamp.
pub(super) fn record_notices(rig: &mut Rig, notices: &Bodies) {
    rig.mc
        .provides
        .lock()
        .unwrap()
        .push(cortexkit_role_compaction::COMPACTION_STATEMENT_SEQ_PROVIDES.into());
    let mut slot = rig.runner.compaction.write().unwrap();
    let compaction = Arc::get_mut(slot.as_mut().unwrap()).unwrap();
    compaction.routes = Arc::new(RecordingRoutes {
        inner: compaction.routes.clone(),
        notices: notices.clone(),
    });
}

pub(super) fn notice(notices: &Bodies, at: usize) -> Value {
    let body = notices.lock().unwrap()[at].clone();
    serde_json::from_slice::<Value>(&body).unwrap()["params"].clone()
}

pub(super) fn sent(notices: &Bodies) -> usize {
    notices.lock().unwrap().len()
}

/// Where the samples go, when a run records them.
fn record_dir() -> Option<std::path::PathBuf> {
    let dir = std::env::var_os("THALAMUS_RECORD_DIR")?;
    let dir = std::path::Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../thalamus-harness-module"
    ))
    .join("../..")
    .join(dir);
    std::fs::create_dir_all(&dir).unwrap();
    Some(dir)
}

async fn a_read_refused_while_the_fill_runs_wakes_its_provider_once(shape: Shape) {
    let notices = Bodies::default();
    let rig = far_session_with(shape, 300, |rig| record_notices(rig, &notices)).await;
    let bound = Duration::from_millis(300);
    *rig.runner.number_fills().wait.lock().unwrap() = Some(bound);
    // A notice the provider receives; a second one with nothing new is dropped.
    rig.runner.compaction_notify(&rig.key).await.unwrap();
    let before = sent(&notices);
    assert!(before >= 1, "no notice went");
    rig.runner.compaction_notify(&rig.key).await.unwrap();
    assert_eq!(sent(&notices), before, "an unchanged notice is dropped");

    // The fill is held: each read waits the bound and is refused, to be asked again.
    let base = base(&rig);
    let mut refused = None;
    for (label, select) in [
        ("a page far below the cut", after(10, 5)),
        (
            "a page from just before the cut",
            after(base.ordinal - 3, 6),
        ),
        ("the cut's message", mids(&[&base.through])),
    ] {
        let started = std::time::Instant::now();
        let (answer, cost) = read(&rig, &params(select, false)).await;
        let refusal = answer.expect_err(label);
        assert!(started.elapsed() >= bound, "{label} waited the bound");
        assert_eq!(refusal.code, super::TRANSIENT, "{label}: {refusal:?}");
        let detail = refusal.detail.clone().unwrap();
        assert_eq!(
            detail["cause"],
            super::INDEX_FILLING,
            "{label}: {refusal:?}"
        );
        assert!(detail["retry_after_ms"].as_u64().is_some(), "{refusal:?}");
        assert_eq!(cost.whole, 0, "{label} read the whole transcript: {cost:?}");
        assert!(cost.listed <= 12, "{label} listed the session: {cost:?}");
        refused = Some(refusal);
    }
    assert_eq!(sent(&notices), before, "no notice while the fill is held");

    // The fill completes: one notice goes.
    rig.runner.number_fills().gate.allow(None);
    rig.runner.until_number_fill_idle(&rig.key).await;
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while sent(&notices) == before {
        assert!(std::time::Instant::now() < deadline, "no wake notice");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(sent(&notices), before + 1, "exactly one wake notice");
    let previous = notice(&notices, before - 1);
    let wake = notice(&notices, before);
    assert_eq!(
        wake["seq"].as_u64(),
        previous["seq"].as_u64().map(|seq| seq + 1),
        "{wake}"
    );
    assert!(
        wake.get("entries")
            .is_none_or(|entries| entries.as_array().is_some_and(Vec::is_empty)),
        "{wake}"
    );
    assert!(
        wake.get("events")
            .is_none_or(|events| events.as_array().is_some_and(Vec::is_empty)),
        "{wake}"
    );
    assert_eq!(wake["newest"], previous["newest"], "{wake}");
    assert!(wake["newest"].is_object(), "{wake}");
    assert_eq!(wake.get("applied_view"), previous.get("applied_view"));
    let (mut conditions, mut previous_conditions) =
        (wake["conditions"].clone(), previous["conditions"].clone());
    let stamp = conditions
        .as_object_mut()
        .unwrap()
        .remove("statement_seq")
        .and_then(|seq| seq.as_u64())
        .expect("the wake carries a stamp");
    let previous_stamp = previous_conditions
        .as_object_mut()
        .unwrap()
        .remove("statement_seq")
        .and_then(|seq| seq.as_u64())
        .unwrap();
    assert!(stamp > previous_stamp, "{previous_stamp} then {stamp}");
    assert!(conditions["statement_epoch"].is_string(), "{wake}");
    assert_eq!(conditions, previous_conditions, "the same conditions");

    // A second completion sends none.
    rig.runner.fill_numbers_now(&rig.key).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        sent(&notices),
        before + 1,
        "a second completion woke the provider"
    );

    if let Some(dir) = record_dir() {
        let refusal = refused.unwrap();
        // As the module's frame loop writes a refusal (`wire::refusal_frame`).
        let body = serde_json::to_vec(&serde_json::to_value(&refusal).unwrap()).unwrap();
        let name = shape.harness();
        std::fs::write(dir.join(format!("{name}-refused-read.json")), body).unwrap();
        let wake = notices.lock().unwrap()[before].clone();
        std::fs::write(dir.join(format!("{name}-wake-notice.json")), wake).unwrap();
    }
}

#[tokio::test]
async fn opencode2_a_read_refused_while_the_fill_runs_wakes_its_provider_once() {
    a_read_refused_while_the_fill_runs_wakes_its_provider_once(Shape::Opencode2).await;
}

#[tokio::test]
async fn pi_a_read_refused_while_the_fill_runs_wakes_its_provider_once() {
    a_read_refused_while_the_fill_runs_wakes_its_provider_once(Shape::Pi).await;
}

#[tokio::test]
async fn claude_code_a_read_refused_while_the_fill_runs_wakes_its_provider_once() {
    a_read_refused_while_the_fill_runs_wakes_its_provider_once(Shape::ClaudeCode).await;
}
