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

/// A worker plan with a compaction item.
pub(crate) fn plan() -> Value {
    let mut plan = worker_plan();
    plan["compaction_item"] =
        json!({"provider":"magic-context","preset":"long-session","params":{"budget":3}});
    plan
}

/// A worker plan with no compaction item.
pub(crate) fn rendering_plan() -> Value {
    worker_plan()
}

/// A plan naming a compaction provider, with no view in place: the turn ends
/// `compaction_unavailable` before any model call, and a step the host starts by itself
/// (a person typing into an attached terminal) is refused too. Neither reaches the
/// model with the host's unmanaged history.
#[tokio::test]
async fn a_compacting_plan_without_a_view_never_reaches_the_model() {
    let f = fixture();
    let mut params = send("hello there", "first");
    params["plan"] = plan();
    let reply = f.call(&owner(), "session.send", params).await.unwrap();
    let run = f
        .call(&owner(), "run.status", json!({"run_id": reply["run_id"]}))
        .await
        .unwrap();
    assert_eq!(run["state"], "error", "{run}");
    assert_eq!(
        run["error"]["provider_code"], "compaction_unavailable",
        "{run}"
    );
    assert_eq!(run["error"]["provider"], "magic-context", "{run}");
    let prompts = f
        .host
        .sessions
        .lock()
        .unwrap()
        .values()
        .map(|s| s.rows.len())
        .sum::<usize>();
    assert_eq!(prompts, 0, "a prompt reached the host");
    use crate::bridge::shim::StepHook;
    let steps = crate::runner::steps::Steps(Arc::downgrade(&f.runner));
    assert_eq!(
        steps
            .hold(&owner().session_ref().unwrap())
            .await
            .unwrap_err(),
        "compaction_unavailable"
    );
}
