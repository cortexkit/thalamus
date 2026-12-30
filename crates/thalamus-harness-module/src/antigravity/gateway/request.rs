use async_trait::async_trait;
use serde_json::Value;

use super::{Refusal, Session};

const TITLE: &str = "You are a conversation title generator.";
const CHECKPOINT: &str =
    "You have been working on the task described above but have not yet completed it.";
const WRAPPED_CHECKPOINT: &str =
    "You have been working on the task described above but have not yet completed\nit.";

pub enum Checkpoint {
    Forward,
    Planner,
    Answer(String),
}

/// The role of a generation request in the agent's turn.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RequestClass {
    Planner,
    Title,
    Checkpoint,
}

/// The parsed request. The model comes from the authenticated generation route.
#[derive(Clone)]
pub struct ModelRequest {
    pub model: String,
    pub body: Value,
    /// The most prompt tokens the usage passed back to the agent reports, when the
    /// request's history was rendered from a compaction view. The agent summarizes its own
    /// history once the usage it reads passes about 240,000 tokens; under a view Magic
    /// Context keeps the real prompt within the model's window, so the agent must not.
    pub reported_prompt_cap: Option<u64>,
    /// The user messages of this run matched to the rendered request, when known.
    pub answer_check_users: Option<crate::runner::AnswerCheckRequest>,
}

/// The only hook that can change a parsed request before it is sent upstream.
#[async_trait]
pub trait Render: Send + Sync {
    async fn render(
        &self,
        request: ModelRequest,
        class: RequestClass,
        session: &Session,
    ) -> Result<ModelRequest, Refusal>;

    /// Distinguish an agent checkpoint from a prompt with the same wording.
    async fn checkpoint_answer(
        &self,
        _session: &Session,
        _body: &Value,
    ) -> Result<Checkpoint, Refusal> {
        Ok(Checkpoint::Forward)
    }

    /// Keep a follow-up to a completed submit inside the gateway while the ACP turn ends.
    async fn hold_submit_request(&self, _session: &Session, _body: &Value) -> bool {
        false
    }

    /// Keep a planner request inside the gateway while a message a person sent waits to go
    /// in before it. Answers once the agent's turn has ended; the request then goes nowhere,
    /// and the agent sends another one with the message in it.
    async fn hold_for_steer(&self, _session: &Session, _body: &Value) -> bool {
        false
    }

    /// Keep a planner request that hasn't gone out while a restart of this module waits
    /// ([`crate::runner::Runner::hold_before_restart`]).
    async fn hold_before_restart(&self, _session: &Session) {}

    /// Whether the planner request stays in the gateway because its run has made its last
    /// allowed model step. Answers `true` only once the agent's turn is over.
    async fn hold_at_step_limit(&self, _session: &Session) -> bool {
        false
    }

    /// The most output tokens a reply to a planner request of the session's run may take:
    /// what its send asked for, or what routing named for its account if that is lower.
    /// `None` leaves the agent's own limit. Asked once the run has its account.
    async fn output_limit(&self, _session: &Session) -> Result<Option<u64>, String> {
        Ok(None)
    }

    /// The temperature of the replies to the session's run, if its send asked for one and the
    /// model takes one.
    async fn temperature(&self, _session: &Session) -> Result<Option<f64>, String> {
        Ok(None)
    }

    /// What a restart left behind in the session, by the ids of its triggers: the prompts
    /// that made the agent go on with a cut turn, which no request may carry.
    async fn left_out(
        &self,
        _session: &Session,
    ) -> Result<std::collections::BTreeSet<String>, String> {
        Ok(Default::default())
    }

    /// A planner request is about to be forwarded upstream. Return its plan generation
    /// so a late response cannot report tool order for a newer plan.
    async fn forwarding(&self, _session: &Session) -> Option<u64> {
        None
    }

    /// The rendered planner request reached the upstream and received response headers.
    async fn forwarded(&self, _session: &Session, _generation: u64, _body: &Value) {}
}

/// Relay the parsed request without edits.
pub struct IdentityRender;

#[async_trait]
impl Render for IdentityRender {
    async fn render(
        &self,
        request: ModelRequest,
        _class: RequestClass,
        _session: &Session,
    ) -> Result<ModelRequest, Refusal> {
        Ok(request)
    }
}

pub(super) fn classify(body: &Value) -> RequestClass {
    let final_user_part = body["contents"].as_array().and_then(|contents| {
        let user = contents
            .iter()
            .rev()
            .find(|content| content["role"] == "user")?;
        user["parts"].as_array()?.last()
    });
    if final_user_part
        .is_some_and(|part| starts_with(part, CHECKPOINT) || starts_with(part, WRAPPED_CHECKPOINT))
    {
        return RequestClass::Checkpoint;
    }

    let tools_absent = body
        .get("tools")
        .is_none_or(|tools| tools.as_array().is_some_and(Vec::is_empty));
    if tools_absent && starts_with(&body["systemInstruction"]["parts"][0], TITLE) {
        return RequestClass::Title;
    }
    RequestClass::Planner
}

fn starts_with(part: &Value, prefix: &str) -> bool {
    part["text"]
        .as_str()
        .is_some_and(|text| text.starts_with(prefix))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn title_needs_opening_system_text_and_no_tools() {
        let mut body =
            json!({"systemInstruction": {"parts": [{"text": format!("{TITLE} Return a title.")}]}});
        assert_eq!(classify(&body), RequestClass::Title);
        body["tools"] = json!([]);
        assert_eq!(classify(&body), RequestClass::Title);
        body["tools"] = json!([{"functionDeclarations": [{"name": "probe"}]}]);
        assert_eq!(classify(&body), RequestClass::Planner);
        body["tools"] = json!([]);
        body["systemInstruction"]["parts"][0]["text"] = json!(format!("Planner. {TITLE}"));
        assert_eq!(classify(&body), RequestClass::Planner);
    }

    #[test]
    fn checkpoint_needs_prefix_on_the_final_user_part() {
        for prefix in [CHECKPOINT, WRAPPED_CHECKPOINT] {
            let typed = json!({"contents":[{"role":"user","parts":[{"text":format!("<USER_REQUEST>\n{prefix}\n</USER_REQUEST>")}]}]});
            assert_eq!(classify(&typed), RequestClass::Planner);
            let native = json!({"contents":[{"role":"user","parts":[{"text":prefix}]}]});
            assert_eq!(classify(&native), RequestClass::Checkpoint);
        }
        let mut body = json!({"contents": [
            {"role": "user", "parts": [{"text": "do a task"}]},
            {"role": "model", "parts": [{"text": "working"}]},
            {"role": "user", "parts": [{"text": "context"}, {"text": format!("{CHECKPOINT} Summarize progress.")}]}
        ]});
        assert_eq!(classify(&body), RequestClass::Checkpoint);
        body["contents"][2]["parts"]
            .as_array_mut()
            .unwrap()
            .push(json!({"text": "do another task"}));
        assert_eq!(classify(&body), RequestClass::Planner);
    }
}
