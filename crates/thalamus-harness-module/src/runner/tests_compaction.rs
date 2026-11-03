//! A session whose plan names a compaction provider, on the in-memory host. The runner
//! keeps the plan's compaction item; these fixtures give tests a session with one.
use super::*;

pub(crate) struct Hosted {
    pub f: Fixture,
}

pub(crate) fn hosted() -> Hosted {
    Hosted { f: fixture() }
}

impl Hosted {
    pub fn restart(&mut self) {
        self.f.restart();
    }
    pub fn session_ref(&self) -> String {
        owner().session_ref().unwrap()
    }
    /// Admit a session whose plan names the provider, and answer its first turn.
    pub async fn admit(&self) -> Value {
        let mut params = send("hello there", "first");
        params["plan"] = plan();
        let reply = self.f.call(&owner(), "session.send", params).await.unwrap();
        self.f
            .host
            .answer(&self.f.host.only(), "general kenobi", Some("call_1"));
        reply
    }
    /// Freeze a compaction item naming Magic Context into the admitted session's
    /// record: the state of a session admitted with one. This build refuses such a plan
    /// at admission, so tests of what a recorded provider may do start from here.
    pub fn freeze_provider(&self) {
        let key = self.session_ref();
        let mut record = self.f.runner.session(&key).unwrap().unwrap();
        record.compaction = Some(
            serde_json::from_value(json!({"provider":"magic-context","preset":"long-session"}))
                .unwrap(),
        );
        self.f
            .runner
            .store
            .write(&key, |tx| tx.put_session(&record, self.f.runner.now()))
            .unwrap();
    }
    pub async fn read(&self) -> Value {
        self.f
            .call(&owner(), "session.read", json!({}))
            .await
            .unwrap()
    }
}

/// What one model step sends: the runner's edits, or why it sends nothing.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum StepOutcome {
    Send(super::tool_result::Rendered),
    Unavailable(&'static str),
}

impl Hosted {
    /// One model step as the plugin takes it: the step is confirmed, then the window's
    /// edits are fetched for the request.
    pub async fn step(&self) -> StepOutcome {
        self.f.confirm_step().await;
        use crate::bridge::shim_v4::WindowIngest;
        match self.f.runner.hold(&self.session_ref(), 0).await {
            Ok(reply) => StepOutcome::Send(super::tool_result::Rendered {
                version: reply["view"]["view_version"].as_u64().unwrap(),
                edits: serde_json::from_value(reply["view"]["edits"].clone()).unwrap(),
            }),
            Err(reason) => StepOutcome::Unavailable(reason),
        }
    }
}

/// The plan these sessions are admitted with. This runner doesn't implement the
/// compaction contract yet, so it names no compaction provider.
pub(crate) fn plan() -> Value {
    worker_plan()
}

/// A worker plan naming a compaction provider.
pub(crate) fn compacting_plan() -> Value {
    let mut plan = worker_plan();
    plan["compaction_item"] =
        json!({"provider":"magic-context","preset":"long-session","params":{"budget":3}});
    plan
}

/// A worker plan with no compaction item.
pub(crate) fn rendering_plan() -> Value {
    worker_plan()
}

/// A plan naming a compaction provider is refused at admission, and nothing is written:
/// this runner doesn't implement the compaction contract yet.
#[tokio::test]
async fn a_plan_naming_a_compaction_provider_is_refused_at_admission() {
    let f = fixture();
    let mut params = send("hello there", "first");
    params["plan"] = compacting_plan();
    let refused = f.call(&owner(), "session.send", params).await.unwrap_err();
    assert_eq!(refused.code, errors::INVALID_PARAMS);
    assert_eq!(refused.detail.unwrap()["field"], "plan.compaction_item");
    assert_eq!(f.sessions_written(), 0);
}

/// A host can refuse a step before the runner has seen that run's prompt land, while
/// the run is still `pending`: the refusal is recorded against that run, which then ends
/// with it, instead of staying open until the idle backstop.
#[tokio::test]
async fn a_step_refused_before_its_prompt_lands_is_recorded_against_its_run() {
    let h = hosted();
    h.admit().await;
    let key = h.session_ref();
    let reply =
        h.f.call(&owner(), "session.send", send("again", "second"))
            .await
            .unwrap();
    let run_id = reply["run_id"].as_str().unwrap().to_owned();
    h.f.runner
        .store
        .write(&key, |tx| {
            let mut run: RunRecord = tx.run(&run_id)?.unwrap();
            run.state = "pending".into();
            tx.put_run(&run_id, &run)
        })
        .unwrap();
    h.f.runner.refuse_step(&key, "plan_stale");
    assert_eq!(
        h.f.runner
            .step_refusal(&key)
            .map(|refusal| (refusal.run_id, refusal.reason)),
        Some((run_id, "plan_stale".to_owned()))
    );
}

/// A session whose plan was frozen naming a compaction provider, with no view in
/// place: its turns end `compaction_unavailable` before any model call, and a step the
/// host starts by itself (a person typing into an attached terminal) is refused too.
/// Neither reaches the model with the host's unmanaged history.
#[tokio::test]
async fn a_frozen_compacting_plan_without_a_view_never_reaches_the_model() {
    let h = hosted();
    h.admit().await;
    let key = h.session_ref();
    h.f.runner
        .store
        .write(&key, |tx| {
            let mut session: SessionRecord = tx.session()?.unwrap();
            session.compaction = Some(crate::neutral::session::Item {
                provider: "magic-context".into(),
                preset: "long-session".into(),
                params: Default::default(),
                composition: Default::default(),
            });
            tx.put_session(&session, 1)
        })
        .unwrap();
    let rows = |f: &Fixture| f.host.session(|host| host.rows.len());
    let before = rows(&h.f);
    let reply =
        h.f.call(&owner(), "session.send", send("again", "second"))
            .await
            .unwrap();
    let run =
        h.f.call(&owner(), "run.status", json!({"run_id": reply["run_id"]}))
            .await
            .unwrap();
    assert_eq!(run["state"], "error", "{run}");
    assert_eq!(
        run["error"]["provider_code"], "compaction_unavailable",
        "{run}"
    );
    assert_eq!(run["error"]["provider"], "magic-context", "{run}");
    assert_eq!(rows(&h.f), before, "the prompt reached the host");
    use crate::bridge::shim::StepHook;
    let steps = super::super::steps::Steps(Arc::downgrade(&h.f.runner));
    assert_eq!(
        steps.hold(&key).await.unwrap_err(),
        "compaction_unavailable"
    );
}
