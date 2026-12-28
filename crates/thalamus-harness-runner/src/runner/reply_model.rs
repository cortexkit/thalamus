//! The model that wrote a reply (llm-runner `reply_model`), as this session's harness recorded it
//! with that reply. Nothing here falls back to the session's selection: a reply whose harness
//! names no model has none.
use super::{host, Refusal, Runner, SessionRecord};
use cortexkit_role_llm_runner::{display::ModelFallback, read::ReplyModel};
use serde_json::Value;

/// Claude Code's name for a text it wrote itself.
const SYNTHETIC: &str = "<synthetic>";

impl Runner {
    /// The model of assistant message `mid`, stored as `message`. With `fallback`, the provider
    /// answered with another model than the one asked for, and that one is named.
    pub(super) fn reply_model(
        &self,
        reference: &str,
        session: &SessionRecord,
        mid: &str,
        message: &Value,
        run: Option<&str>,
        fallback: Option<&ModelFallback>,
    ) -> Result<Option<ReplyModel>, Refusal> {
        let recorded = match session.harness.as_str() {
            host::CLAUDE_CODE => {
                let facts = self.claude_display_facts(reference, mid)?;
                Some((facts.provider, facts.model))
            }
            // The agent's journal does not name the model, so read the run's selection
            // at this reply rather than its latest selection.
            host::ANTIGRAVITY => match run {
                Some(run) => self.store.snapshot(reference, |tx| {
                    let Some(run) = tx.run_summary::<super::read::RunMeta>(run)? else {
                        return Ok(None);
                    };
                    if !run.model_boundaries.is_empty() {
                        if let Some(selection) =
                            tx.entry_ordinal(&run.lineage, mid)?.and_then(|ordinal| {
                                super::model_change::Boundary::selection_at(
                                    &run.model_boundaries,
                                    ordinal,
                                )
                            })
                        {
                            return Ok(Some((selection.provider.clone(), selection.model.clone())));
                        }
                    }
                    if let Some(previous) = run.before_trial_model() {
                        return Ok(Some((previous.provider.clone(), previous.model.clone())));
                    }
                    Ok(run.model.map(|model| (model.provider, model.model)))
                })?,
                None => None,
            },
            harness => in_message(harness, message),
        };
        Ok(recorded.and_then(|(provider, model)| wrote(provider, model, fallback)))
    }
}

/// The provider and model that a harness stores inside its reply.
fn in_message(harness: &str, message: &Value) -> Option<(String, String)> {
    let (provider, model) = match harness {
        host::OPENCODE2 => {
            let model = &message["model"];
            (&model["providerID"], &model["id"])
        }
        host::PI => {
            let reply = &message["message"];
            (&reply["provider"], &reply["model"])
        }
        _ => return None,
    };
    Some((provider.as_str()?.to_owned(), model.as_str()?.to_owned()))
}

/// An id that [`ReplyModel::new`] refuses is left out, never repaired.
fn wrote(provider: String, model: String, fallback: Option<&ModelFallback>) -> Option<ReplyModel> {
    let model = match fallback {
        Some(fallback) => {
            let answered = fallback.answered.as_str();
            let own = answered
                .strip_prefix(provider.as_str())
                .and_then(|rest| rest.strip_prefix('/'));
            own.unwrap_or(answered).to_owned()
        }
        None => model,
    };
    if model == SYNTHETIC {
        return None;
    }
    ReplyModel::new(provider, model).ok()
}

#[cfg(test)]
mod tests {
    use super::super::stand_in::{fixture, owner};
    use super::*;
    use serde_json::json;

    #[test]
    fn a_reply_names_the_model_its_harness_stored() {
        let opencode = json!({"type": "assistant", "model": {"providerID": "llm-gateway",
            "id": "acme/large-1", "variant": "high"}});
        let pi = json!({"type": "message", "message": {"role": "assistant",
            "provider": "anthropic", "model": "claude-opus-5-6"}});
        assert_eq!(
            in_message(host::OPENCODE2, &opencode),
            Some(("llm-gateway".into(), "acme/large-1".into()))
        );
        assert_eq!(
            in_message(host::PI, &pi),
            Some(("anthropic".into(), "claude-opus-5-6".into()))
        );
        for (harness, message) in [
            (host::OPENCODE2, json!({"type": "assistant"})),
            (host::PI, json!({"message": {"model": "claude-opus-5-6"}})),
        ] {
            assert_eq!(in_message(harness, &message), None, "{message}");
        }
    }

    #[test]
    fn the_model_that_answered_is_named_and_no_other_word() {
        let name = |provider: &str, model: &str, fallback: Option<(&str, &str)>| {
            let fallback = fallback.map(|(asked, got)| ModelFallback::new(asked, got).unwrap());
            wrote(provider.into(), model.into(), fallback.as_ref()).map(|m| (m.provider, m.model))
        };
        let anthropic = |model: &str| Some(("anthropic".to_owned(), model.to_owned()));
        assert_eq!(name("anthropic", "a", None), anthropic("a"));
        assert_eq!(
            name("anthropic", "a", Some(("anthropic/a", "anthropic/b"))),
            anthropic("b")
        );
        assert_eq!(name("anthropic", "a", Some(("a", "b"))), anthropic("b"));
        assert_eq!(name("anthropic", SYNTHETIC, None), None);
        assert_eq!(name("anthropic", "", None), None);
        assert_eq!(name("", "a", None), None);
    }

    /// A read serves it beside the reply, only with display facts, and never on the prompt.
    #[tokio::test]
    async fn a_read_serves_the_model_beside_the_reply() {
        let f = fixture();
        let send = json!({"prompt": "which model?", "send_id": "a",
            "model": {"provider": "anthropic", "model": "claude-opus-5"}});
        f.call(&owner(), "session.send", send).await.unwrap();
        f.handover_finished(&owner().session_ref().unwrap()).await;
        let host = f.host.only();
        f.host.answer(&host, "this one");
        f.host.sessions.lock().unwrap().get_mut(&host).unwrap().rows[1]["model"] =
            json!({"providerID": "acme", "id": "large-1"});
        for facts in [true, false] {
            let page = f
                .call(
                    &owner(),
                    "session.read",
                    json!({"from_ordinal": 1, "include_display_facts": facts}),
                )
                .await
                .unwrap();
            let served: Vec<&Value> = page["messages"]
                .as_array()
                .unwrap()
                .iter()
                .map(|message| &message["reply_model"])
                .collect();
            let expected = match facts {
                true => json!({"provider": "acme", "model": "large-1"}),
                false => Value::Null,
            };
            assert_eq!(served, [&Value::Null, &expected], "{page}");
        }
    }
}
