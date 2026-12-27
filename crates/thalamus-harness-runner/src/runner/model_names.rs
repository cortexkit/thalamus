//! Tool names at the model boundary. The frozen plan and tool routes keep their own names.

use super::{store, Runner, SessionRecord};
use broca_protocol::tool_name_alias::{normalize_in, NameGrammar, ToolNameMap};
use serde_json::Value;

/// One grammar even if the session switches providers.
const GRAMMAR: NameGrammar = NameGrammar::LetterFirst;

/// Whether `name` has the form of an alias: it ends with `_` and six letters or digits. Few
/// other names do, so a call's plan or record is looked up only for these.
fn can_be_alias(name: &str) -> bool {
    let suffix = name.len().checked_sub(7).map(|at| &name.as_bytes()[at..]);
    suffix.is_some_and(|suffix| {
        suffix[0] == b'_' && suffix[1..].iter().all(u8::is_ascii_alphanumeric)
    })
}

/// Empty when every name goes to the model as it is, which holds for most plans.
#[derive(Default)]
pub(super) struct ModelNames(ToolNameMap);

impl ModelNames {
    pub(super) fn from_names<N: AsRef<str>>(
        names: impl IntoIterator<Item = N, IntoIter: Clone>,
    ) -> Self {
        let names = names.into_iter();
        let fits = |name: N| normalize_in(name.as_ref(), GRAMMAR) == name.as_ref();
        if names.clone().all(fits) {
            return Self::default();
        }
        // Ordinary additions keep their predecessors' aliases; on a collision the map gives
        // valid names priority.
        Self(ToolNameMap::from_names_in(names, GRAMMAR))
    }

    pub(super) fn from_tools(tools: &Value) -> Self {
        Self::from_names(
            tools
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|tool| tool.get("name").and_then(Value::as_str)),
        )
    }

    pub(super) fn for_session(session: &SessionRecord) -> Self {
        Self::from_names(&session.baseline.tool_names)
    }

    pub(super) fn including_removed(session: &SessionRecord, removed: &[String]) -> Self {
        Self::from_names(session.baseline.tool_names.iter().chain(removed))
    }

    pub(super) fn model_name<'a>(&'a self, plan_name: &'a str) -> &'a str {
        self.0.wire_name(plan_name)
    }

    pub(super) fn plan_name<'a>(&'a self, model_name: &'a str) -> &'a str {
        self.0.canonical_name(model_name)
    }

    /// The plan's name of a call that the host stored as `name`. When the tool has left the
    /// plan since, the call's own record still has it: `recorded` looks that up.
    pub(super) fn of_call(
        &self,
        name: &str,
        recorded: impl FnOnce() -> rusqlite::Result<Option<String>>,
    ) -> rusqlite::Result<String> {
        let plan = self.plan_name(name);
        if plan != name || !can_be_alias(name) {
            return Ok(plan.to_owned());
        }
        Ok(recorded()?.unwrap_or_else(|| name.to_owned()))
    }

    /// [`Self::of_call`] for a call recorded under `key`.
    pub(super) fn of_keyed_call(
        &self,
        tx: &store::Tx<'_>,
        name: &str,
        key: Option<&str>,
    ) -> rusqlite::Result<String> {
        self.of_call(name, || {
            Ok(key.map(|key| tx.recorded_tool(key)).transpose()?.flatten())
        })
    }

    pub(super) fn render_tools(&self, tools: &mut Value) {
        for tool in tools.as_array_mut().into_iter().flatten() {
            if let Some(name) = tool.get_mut("name") {
                if let Some(original) = name.as_str() {
                    let model_name = self.model_name(original);
                    if model_name != original {
                        *name = Value::String(model_name.to_owned());
                    }
                }
            }
        }
    }

    pub(super) fn render_surface(surface: &mut Value) {
        let names = Self::from_tools(&surface["tools"]);
        names.render_tools(&mut surface["tools"]);
        let waits = super::pre_tool::WAITS;
        if let Some(Value::Object(plan_waits)) = surface.get_mut(waits).map(Value::take) {
            surface[waits] = Value::Object(
                plan_waits
                    .into_iter()
                    .map(|(name, wait)| (names.model_name(&name).to_owned(), wait))
                    .collect(),
            );
        }
    }
}

impl Runner {
    pub(crate) fn plan_call_name(
        &self,
        reference: &str,
        name: &str,
        key: Option<&str>,
    ) -> Result<String, crate::Error> {
        // Nearly every call has its plan's own name, and then nothing needs to be read.
        if !can_be_alias(name) {
            return Ok(name.to_owned());
        }
        self.store.snapshot(reference, |tx| {
            let Some(basis) = tx.session_projection::<InboundNames>(&[
                "$.baseline.tool_names",
                "$.change.mid_run.removed",
            ])?
            else {
                return Ok(name.to_owned());
            };
            let tools = basis.tools.unwrap_or_default();
            let names = ModelNames::from_names(&tools);
            let plan = names.plan_name(name);
            if plan != name || tools.iter().any(|tool| tool == name) {
                return Ok(plan.to_owned());
            }
            // A retry can still carry the old name after its tool has left the plan.
            if let Some(record) = key
                .map(|key| tx.tool_call_record(key))
                .transpose()?
                .flatten()
            {
                let old = ModelNames::from_names([&record.tool]);
                if old.model_name(&record.tool) == name {
                    return Ok(record.tool);
                }
            }
            if let Some(removed) = basis.removed {
                let names = ModelNames::from_names(tools.iter().chain(&removed));
                return Ok(names.plan_name(name).to_owned());
            }
            Ok(name.to_owned())
        })
    }
}

#[derive(serde::Deserialize)]
struct InboundNames {
    tools: Option<Vec<String>>,
    removed: Option<Vec<String>>,
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;
    use crate::runner::{stand_in, Binding};
    use serde_json::json;

    const NAME: &str = "probe.search_code";
    const ALIAS: &str = "probe_search_code_HuyCFG";

    async fn aliased_session() -> (stand_in::Fixture, Binding, String, Value) {
        let fixture = stand_in::fixture();
        let owner = stand_in::owner();
        let reference = owner.session_ref().unwrap();
        let sent = fixture
            .call(
                &owner,
                "session.send",
                crate::runner::tests::send("go", "aliases"),
            )
            .await
            .unwrap();
        fixture.handover_finished(&reference).await;
        fixture.observe(&reference).await;
        let mut session = fixture.runner.session(&reference).unwrap().unwrap();
        session.baseline.tool_names = vec![NAME.into()];
        session.frozen.make_mut().insert(
            super::super::session_change::HOST_TOOLS.into(),
            json!([{"name":NAME,"input_schema":{"type":"object"}}]),
        );
        fixture
            .runner
            .store
            .write(&reference, |tx| tx.put_session(&session, 1_000_000))
            .unwrap();
        (fixture, owner, reference, sent["run_id"].clone())
    }

    #[tokio::test]
    async fn model_names_surface_offers_the_alias_and_keeps_the_frozen_name() {
        let (fixture, _, reference, _) = aliased_session().await;
        let surface = fixture.runner.surface_on_record(&reference).unwrap();
        assert_eq!(surface["tools"][0]["name"], ALIAS);
        let session = fixture.runner.session(&reference).unwrap().unwrap();
        assert_eq!(
            session.frozen[super::super::session_change::HOST_TOOLS][0]["name"],
            NAME
        );
    }

    #[tokio::test]
    async fn model_names_ingress_resolves_the_alias_and_passes_through_unknown_names() {
        let (fixture, _, reference, _) = aliased_session().await;
        assert_eq!(
            fixture
                .runner
                .plan_call_name(&reference, ALIAS, None)
                .unwrap(),
            NAME
        );
        assert_eq!(
            fixture
                .runner
                .plan_call_name(&reference, "unknown", None)
                .unwrap(),
            "unknown"
        );
    }

    /// The tool left the plan, and the plan change that removed it is long done. A retry of
    /// the call still has the old name, and only the call's own record knows the tool.
    #[tokio::test]
    async fn model_names_ingress_resolves_a_retry_of_a_tool_that_left_the_plan() {
        let (fixture, _, reference, _) = aliased_session().await;
        let mut session = fixture.runner.session(&reference).unwrap().unwrap();
        session.baseline.tool_names = vec!["other".into()];
        let mut call = crate::runner::tests_result_cut::record("call-key", "call");
        call.tool = NAME.into();
        fixture
            .runner
            .store
            .write(&reference, |tx| {
                tx.put_session(&session, 1_000_000)?;
                tx.record_tool_call(&call, 1)
            })
            .unwrap();
        let named = |key| fixture.runner.plan_call_name(&reference, ALIAS, key);
        assert_eq!(named(Some("call-key")).unwrap(), NAME);
        assert_eq!(named(None).unwrap(), ALIAS);
    }

    #[tokio::test]
    async fn model_names_readers_name_the_plan_tool_without_changing_the_message() {
        let (fixture, owner, _, run) = aliased_session().await;
        fixture.host.reply(
            &fixture.host.only(),
            json!([{"type":"tool","id":"dotted","name":ALIAS,
            "state":{"status":"completed","input":{},"content":[{"type":"text","text":"RAN"}]}}]),
        );
        fixture.observe(&owner.session_ref().unwrap()).await;
        let read = fixture
            .call(
                &owner,
                "session.read",
                json!({"include_display_facts":true}),
            )
            .await
            .unwrap();
        let reply = read["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["message"]["type"] == "assistant")
            .unwrap();
        assert_eq!(reply["message"]["content"][0]["name"], ALIAS, "{reply}");
        assert_eq!(reply["tool_times"][0]["name"], NAME, "{reply}");
        let calls = fixture
            .call(&owner, "run.tool_calls", json!({"run_id":run}))
            .await
            .unwrap();
        assert_eq!(calls["calls"][0]["name"], NAME, "{calls}");
        let display = fixture
            .call(&owner, "session.history", json!({"form":"display"}))
            .await
            .unwrap();
        let row = display["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["mid"] == reply["mid"])
            .unwrap();
        assert!(
            row["row"]["parts"]
                .as_array()
                .unwrap()
                .iter()
                .any(|part| part["name"] == NAME),
            "{row}"
        );
        let mut subscription = fixture
            .runner
            .subscribe(&owner, &json!({"from":"start"}))
            .await
            .unwrap();
        let events = fixture.runner.poll_later(&mut subscription).await.unwrap();
        assert!(
            events
                .iter()
                .any(|frame| frame["event"]["type"] == "tool_started"
                    && frame["event"]["name"] == NAME),
            "{events:?}"
        );
    }

    #[test]
    fn model_names_leave_a_valid_recorded_surface_byte_identical() {
        const RECORDED: &str = r#"{"generation":1,"system_text":"You are the plan's agent.","tools":[{"description":"The board.","input_schema":{"properties":{"path":{"type":"string"}},"type":"object"},"name":"board"}]}"#;
        let mut surface = serde_json::from_str(RECORDED).unwrap();
        ModelNames::render_surface(&mut surface);
        assert_eq!(surface.to_string().as_bytes(), RECORDED.as_bytes());
    }

    #[test]
    fn model_names_are_distinct_reversible_and_stable_on_ordinary_additions() {
        let long = "x".repeat(90);
        let names = ["a.b", "a_b", "a/b", "3d", long.as_str(), "größe"];
        let map = ModelNames::from_names(names);
        let after = ModelNames::from_names(names.into_iter().chain(["added.tool"]));
        let aliases: BTreeSet<_> = names.into_iter().map(|name| map.model_name(name)).collect();
        assert_eq!(aliases.len(), names.len());
        assert_eq!(map.model_name("a_b"), "a_b");
        assert_eq!(map.plan_name("not_on_the_plan"), "not_on_the_plan");
        for name in names {
            let alias = map.model_name(name);
            assert!((1..=64).contains(&alias.len()), "{name}: {alias}");
            let mut bytes = alias.bytes();
            assert!(bytes
                .next()
                .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_'));
            assert!(bytes.all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-')));
            assert_eq!(map.plan_name(alias), name);
            assert_eq!(after.model_name(name), alias);
        }
    }
}
