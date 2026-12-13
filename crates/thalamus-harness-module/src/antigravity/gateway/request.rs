use serde_json::Value;

use super::{Refusal, Session};

const TITLE: &str = "You are a conversation title generator.";
const CHECKPOINT: &str =
    "You have been working on the task described above but have not yet completed it.";

/// The role of a generation request in the agent's turn.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RequestClass {
    Planner,
    Title,
    Checkpoint,
}

/// The parsed request. The model comes from the authenticated generation route.
pub struct ModelRequest {
    pub model: String,
    pub body: Value,
}

/// The only hook that can change a parsed request before it is sent upstream.
pub trait Render: Send + Sync {
    fn render(
        &self,
        request: ModelRequest,
        class: RequestClass,
        session: &Session,
    ) -> Result<ModelRequest, Refusal>;
}

/// Relay the parsed request without edits.
pub struct IdentityRender;

impl Render for IdentityRender {
    fn render(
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
    if final_user_part.is_some_and(|part| starts_with(part, CHECKPOINT)) {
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
