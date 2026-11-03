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
