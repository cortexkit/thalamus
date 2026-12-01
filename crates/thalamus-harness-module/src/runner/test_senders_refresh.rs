use super::test_fakes::FakeProvider;
use super::{Binding, Refusal, Runner};
use cortexkit_role_llm_runner::delivery_order::{template_digest, PlanSender, Template};
use cortexkit_role_tool_provider::catalog::ToolVersion;
use serde_json::{json, value::RawValue, Value};
use std::collections::BTreeMap;

pub(crate) const SENDER: &str = "notifier";
pub(crate) const SECOND: &str = "Sender refresh second turn.";
pub(crate) const RENDERED: &str = "New sender template 3.";
const CHANGED_DESCRIPTION: &str = "Same tool, with a description updated after admission.";
const PROVIDER: &str = "prefrontal-core";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Case {
    Control,
    Immediately,
    NotesUntilRebuild,
    ImmediatelyWithCatalogChange,
    NotesUntilRebuildWithCatalogChange,
}

pub(crate) enum ToolOrder {
    Unchanged,
    ChangedToolLast,
}

impl Case {
    fn policy(self) -> Option<&'static str> {
        match self {
            Self::Control => None,
            Self::Immediately | Self::ImmediatelyWithCatalogChange => Some("immediately"),
            Self::NotesUntilRebuild | Self::NotesUntilRebuildWithCatalogChange => {
                Some("notes_until_rebuild")
            }
        }
    }

    pub(crate) fn applies_catalog(self) -> bool {
        self == Self::ImmediatelyWithCatalogChange
    }

    fn leaves_catalog_pending(self) -> bool {
        self == Self::NotesUntilRebuildWithCatalogChange
    }

    fn changes_catalog(self) -> bool {
        self.applies_catalog() || self.leaves_catalog_pending()
    }

    pub(crate) fn is_control(self) -> bool {
        self == Self::Control
    }

    pub(crate) fn prepare_catalog(self, provider: &FakeProvider, tool: &str) {
        if self.changes_catalog() {
            provider
                .tool_versions
                .lock()
                .unwrap()
                .insert((PROVIDER.into(), tool.into()), ToolVersion::new(1, 0, 0));
        }
    }

    pub(crate) async fn refresh(
        self,
        runner: &Runner,
        owner: &Binding,
        provider: &FakeProvider,
        tool: &str,
        plan: Value,
    ) {
        let Some(policy) = self.policy() else {
            return;
        };
        if self.changes_catalog() {
            provider
                .tool_descriptions
                .lock()
                .unwrap()
                .insert((PROVIDER.into(), tool.into()), CHANGED_DESCRIPTION.into());
            provider
                .catalog_salt
                .lock()
                .unwrap()
                .insert(PROVIDER.into(), "-description-changed".into());
        }
        let body = json!({"method": "session.refresh", "params": {
            "plan": with_sender(plan, true), "policy": policy, "generation": 1,
        }});
        let reply = Box::pin(runner.dispatch(owner, body.to_string().as_bytes()))
            .await
            .unwrap_or_else(|refusal| panic!("{self:?}: {refusal:?}"));
        let reply: Value = serde_json::from_str(&reply).unwrap();
        assert_eq!(reply["accepted_generation"], 1, "{self:?}: {reply}");
    }

    pub(crate) fn assert_catalog_pending(self, runner: &Runner, binding: &Binding) {
        if self.leaves_catalog_pending() {
            let session = runner
                .session(&binding.session_ref().unwrap())
                .unwrap()
                .unwrap();
            assert_eq!(session.baseline.applied_generation, 0);
            let pending = session
                .change
                .pending
                .expect("the changed catalog should wait for a rebuild");
            assert_eq!(pending.generation, 1);
            assert!(
                pending.tools_changed,
                "the refresh did not pick up the changed description"
            );
            assert!(!pending.system_changed);
            assert!(
                pending.removed.is_empty(),
                "the catalog change removed a tool"
            );
        }
    }

    pub(crate) fn assert_after_request(
        self,
        runner: &Runner,
        store: &cortexkit_store::SqliteStore,
        binding: &Binding,
    ) {
        let reference = binding.session_ref().unwrap();
        let session = runner.session(&reference).unwrap().unwrap();
        assert_eq!(
            session.baseline.accepted_generation,
            u64::from(!self.is_control())
        );
        if self.leaves_catalog_pending() {
            self.assert_catalog_pending(runner, binding);
        } else {
            assert_eq!(
                session.baseline.applied_generation,
                u64::from(!self.is_control())
            );
            assert!(
                session.change.pending.is_none(),
                "{self:?}: the change is still pending"
            );
        }
        if !self.applies_catalog() {
            assert!(
                !session.change.ride_due,
                "{self:?}: a model surface change is waiting to ride"
            );
        }
        assert!(
            session.change.notes.is_empty(),
            "{self:?}: a plan note is still placed"
        );
        assert!(
            !note_written(store, &reference),
            "{self:?}: a plan note was written"
        );
        assert_eq!(
            runner.stored_floor(&reference).is_some(),
            self.applies_catalog(),
            "{self:?}: unexpected signed floor"
        );
    }

    pub(crate) fn assert_next_request(
        self,
        control: &[u8],
        refreshed: &[u8],
        tool_order: ToolOrder,
    ) {
        if !self.applies_catalog() {
            assert_same_request(control, refreshed, RENDERED);
            assert_signed_request(refreshed, RENDERED);
            return;
        }

        let before: BTreeMap<&str, &RawValue> = serde_json::from_slice(control).unwrap();
        let after: BTreeMap<&str, &RawValue> = serde_json::from_slice(refreshed).unwrap();
        assert!(before.keys().eq(after.keys()), "request fields changed");
        let different: Vec<_> = before
            .iter()
            .filter(|(key, value)| value.get() != after[*key].get())
            .map(|(key, _)| *key)
            .collect();
        assert_eq!(
            different,
            ["messages", "tools"],
            "request fields with changed bytes"
        );

        let mut expected: Value = serde_json::from_slice(control).unwrap();
        let actual: Value = serde_json::from_slice(refreshed).unwrap();
        let tools = expected["tools"].as_array_mut().unwrap();
        let updated: Vec<_> = actual["tools"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|tool| tool["description"] == CHANGED_DESCRIPTION)
            .collect();
        assert_eq!(
            updated.len(),
            1,
            "one tool should carry the changed description: {actual}"
        );
        let changed = tools
            .iter()
            .position(|tool| tool["name"] == updated[0]["name"])
            .expect("the changed description should belong to a kept tool name");
        assert_ne!(tools[changed]["description"], CHANGED_DESCRIPTION);
        tools[changed]["description"] = json!(CHANGED_DESCRIPTION);
        if matches!(tool_order, ToolOrder::ChangedToolLast) {
            // The Pi extension re-registers the tool whose description changed.
            // Pi 1.7.0 places it after the kept tools, and the cache breakpoint
            // in the captured Anthropic request stays on the last tool.
            assert!(changed < tools.len() - 1);
            let mut tool = tools.remove(changed);
            let last = tools.last_mut().unwrap().as_object_mut().unwrap();
            tool["cache_control"] = last
                .remove("cache_control")
                .expect("the last tool marks the cache breakpoint");
            tools.push(tool);
        }
        for message in expected["messages"].as_array_mut().unwrap() {
            if let Some(blocks) = message["content"].as_array_mut() {
                blocks.retain(|block| !signed_block(block));
            }
        }
        assert_eq!(
            actual, expected,
            "unexpected model request after updating the kept tool and retiring signed thinking"
        );
    }
}

fn template(new: bool) -> Template {
    let (id, text) = if new {
        ("new-note", "New sender template {n}.")
    } else {
        ("old-note", "Old sender template {n}.")
    };
    serde_json::from_value(json!({"id": id, "text": text,
        "slots": {"n": {"type": "integer", "min": 1, "max": 9}}}))
    .unwrap()
}

pub(crate) fn with_sender(mut plan: Value, new: bool) -> Value {
    plan["senders"] = json!([PlanSender::new(SENDER)
        .with_idle_start()
        .with_templates(vec![template(new)])]);
    plan
}

pub(crate) fn template_send(new: bool) -> Value {
    let template = template(new);
    json!({"send_id": template.id, "delivery": ["idle_start"],
        "template": {"id": template.id, "digest": template_digest(&template), "slots": {"n": 3}}})
}

pub(crate) async fn assert_old_template_refused(runner: &Runner, sender: &Binding) {
    let body = json!({"method": "session.send", "params": template_send(false)}).to_string();
    let refusal: Refusal = Box::pin(runner.dispatch(sender, body.as_bytes()))
        .await
        .expect_err("the refresh did not retire the old template id");
    assert_eq!(refusal.code, "invalid_params", "{refusal:?}");
    assert_eq!(refusal.detail.unwrap()["field"], "template");
}

pub(crate) fn assert_signed_request(body: &[u8], prompt: &str) {
    let request: Value = serde_json::from_slice(body).unwrap();
    let messages = request["messages"].as_array().unwrap();
    let last = messages.last().unwrap();
    assert_eq!(last["role"], "user", "{last}");
    assert!(last["content"].to_string().contains(prompt), "{last}");
    assert!(
        messages.iter().any(|message| {
            message["role"] == "assistant"
                && message["content"]
                    .as_array()
                    .is_some_and(|blocks| blocks.iter().any(signed_block))
        }),
        "missing signed thinking block in the request for {prompt}: {}",
        String::from_utf8_lossy(body)
    );
}

fn signed_block(block: &Value) -> bool {
    block["type"] == "thinking"
        && block["thinking"] == "Thought SENDERS"
        && block["signature"] == "SIG_SENDERS"
}

pub(crate) fn assert_same_request(control: &[u8], refreshed: &[u8], prompt: &str) {
    if control != refreshed {
        let offset = control
            .iter()
            .zip(refreshed)
            .position(|(a, b)| a != b)
            .unwrap_or_else(|| control.len().min(refreshed.len()));
        let window = |body: &[u8]| {
            String::from_utf8_lossy(&body[offset.saturating_sub(40)..body.len().min(offset + 120)])
                .into_owned()
        };
        panic!("the request for {prompt} differs at byte {offset} (control length {}, refreshed length {}):\ncontrol: {}\nrefreshed: {}",
            control.len(), refreshed.len(), window(control), window(refreshed));
    }
}

fn note_written(store: &cortexkit_store::SqliteStore, reference: &str) -> bool {
    // Applying a change clears placed notes. The event log also catches a note that
    // was written and later cleared before the run ended.
    store
        .with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM harness_runner_event WHERE session_ref=?1
                AND json_extract(event,'$.event')='plan_note_delivered')",
                [reference],
                |row| row.get(0),
            )
        })
        .unwrap()
}
