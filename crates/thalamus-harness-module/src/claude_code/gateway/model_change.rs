//! A main step whose run takes another model.
//!
//! The host writes a newly picked model for the plugin, and Claude Code's next request goes
//! out on it. When the provider refuses that first request before any answer, the run can go
//! back to its earlier model: the gateway then sends the same request again on that model,
//! and Claude Code never hears of the refusal. The same happens to a request that Claude Code
//! built for a pick that was taken back meanwhile.
use super::scan::{self, Edits, Malformed};
use super::*;
use crate::runner::model_change::RequestFailure;
use cortexkit_role_llm_runner::run::RunError;

/// What Claude Code writes for its model into a request, apart from the conversation, the
/// system text and the tools: kept from a request of the run's own model, for sending
/// another one on that model.
#[derive(Clone, Debug, PartialEq)]
pub struct Shape {
    pub model: String,
    pub effort: Option<String>,
    /// The other top-level members of the request, such as its output limit and thinking.
    members: Vec<(String, Value)>,
    betas: Option<HeaderValue>,
}

const BETAS: &str = "anthropic-beta";
/// What belongs to the chat and not to the model.
const OF_THE_CHAT: [&str; 5] = ["messages", "system", "tools", "metadata", "stream"];

impl Shape {
    pub fn of(sent: &Value, headers: &HeaderMap) -> Option<Self> {
        let model = sent["model"].as_str()?.to_owned();
        let members = sent
            .as_object()?
            .iter()
            .filter(|(key, _)| !OF_THE_CHAT.contains(&key.as_str()))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        Some(Self {
            model,
            effort: effort_of(sent),
            members,
            betas: headers.get(BETAS).cloned(),
        })
    }

    /// The shape of a request to `model` when none of the run's own was seen, as after a
    /// restart of the module: `sent`'s own but for the model and the effort.
    pub fn from_request(
        sent: &Value,
        headers: &HeaderMap,
        model: &str,
        effort: Option<&str>,
    ) -> Option<Self> {
        let mut sent = sent.clone();
        sent["model"] = json!(model);
        match effort {
            Some(effort) => sent["output_config"]["effort"] = json!(effort),
            None => {
                if let Some(config) = sent["output_config"].as_object_mut() {
                    config.remove("effort");
                }
            }
        }
        Self::of(&sent, headers)
    }

    /// `body` as Claude Code would have written it for this model. The conversation, the
    /// system text and the tools keep their bytes, except the effort that Claude Code sets
    /// behind the newest messages.
    pub(super) fn put_on(&self, body: &[u8]) -> Result<Bytes, Malformed> {
        let root = scan::root(body)?;
        let top = scan::object(body, &root)?;
        let mut out = b"{".to_vec();
        for (key, value) in &self.members {
            push_member(&mut out, key, value.to_string().as_bytes());
        }
        for key in OF_THE_CHAT {
            let Some(member) = scan::member(&top, key) else {
                continue;
            };
            let value = &body[member.value.clone()];
            match (key, &self.effort) {
                ("messages", Some(effort)) => {
                    push_member(&mut out, key, &with_last_effort(value, effort)?)
                }
                _ => push_member(&mut out, key, value),
            }
        }
        out.push(b'}');
        Ok(out.into())
    }

    /// A whole request in this shape.
    fn put_on_request(
        &self,
        parts: &hyper::http::request::Parts,
        body: &[u8],
    ) -> Result<(hyper::http::request::Parts, Bytes, Value), Refusal> {
        let body = self
            .put_on(body)
            .map_err(|error| Refusal::invalid(&format!("{error:?}")))?;
        let value = serde_json::from_slice(&body)
            .map_err(|_| Refusal::invalid("the request body is not JSON"))?;
        let mut parts = parts.clone();
        self.put_on_headers(&mut parts.headers);
        Ok((parts, body, value))
    }

    fn put_on_headers(&self, headers: &mut HeaderMap) {
        match &self.betas {
            Some(betas) => {
                headers.insert(BETAS, betas.clone());
            }
            None => {
                headers.remove(BETAS);
            }
        }
    }
}

fn push_member(out: &mut Vec<u8>, key: &str, value: &[u8]) {
    if out.len() > 1 {
        out.push(b',');
    }
    out.extend(json!(key).to_string().as_bytes());
    out.push(b':');
    out.extend(value);
}

/// The effort that a request asks for.
pub fn effort_of(sent: &Value) -> Option<String> {
    sent["output_config"]["effort"].as_str().map(str::to_owned)
}

/// `messages` with `effort` in the effort setting that stands behind the newest reply, if
/// there is one. Earlier settings belong to earlier steps.
fn with_last_effort(messages: &[u8], effort: &str) -> Result<Vec<u8>, Malformed> {
    let mut edits = Edits::default();
    let root = scan::root(messages)?;
    for message in scan::array(messages, &root)?.iter().rev() {
        let fields = scan::object(messages, message)?;
        let role =
            scan::member(&fields, "role").and_then(|role| scan::string(messages, &role.value));
        match role.as_deref() {
            Some("assistant") => break,
            Some("system") => {}
            _ => continue,
        }
        let Some(config) = scan::member(&fields, "output_config")
            .filter(|config| scan::is_object(messages, &config.value))
        else {
            continue;
        };
        if let Some(set) = scan::member(&scan::object(messages, &config.value)?, "effort") {
            edits.replace(set.value.clone(), json!(effort).to_string().into_bytes());
            break;
        }
    }
    edits.apply(messages)
}

/// What the model of a main step is to its run.
#[derive(Debug, PartialEq)]
pub enum StepModel {
    /// The run's own.
    Own,
    /// The first one of a newly picked model. Until the provider answers, the run can go
    /// back to its earlier model. Claude Code changes the effort only with the next turn, so
    /// a request for another effort is sent in the shape given here.
    Trial(Option<Shape>),
    /// One that the run doesn't have any more: the request is sent in this shape instead.
    Instead(Shape),
}

/// How a main step ended for the gateway.
pub(super) enum Step {
    Answered(Response<GatewayBody>),
    /// The provider didn't answer the first request of a newly picked model. The run hears
    /// of it only when it stays on that model.
    TrialRefused(Response<GatewayBody>, Box<Told>),
}

/// What a session's run learns of the provider's answer to a step.
pub(super) struct Told {
    pub run: AdmittedRun,
    pub status: StatusCode,
    pub replay: Option<refused::Provider400>,
    pub too_long: Option<String>,
    pub media: Option<(String, cortexkit_role_compaction::media::MediaOver)>,
    pub retry_after_secs: Option<f64>,
    pub backoff_at_ms: Option<u64>,
}

impl Told {
    pub(super) fn tell(self, state: &State, hosted: &HostedSession) {
        let (sessions, session) = (&state.sessions, &hosted.session_ref);
        self.run.answered(self.status, self.replay);
        if let Some(message) = &self.too_long {
            sessions.provider_refused_as_too_long(session, message);
        }
        let status = self.status.as_u16();
        sessions.provider_media_answered(session, status, self.media);
        sessions.provider_answered(session, status, self.retry_after_secs, self.backoff_at_ms);
    }
}

/// Serve a main step, on another model than Claude Code wrote it for when it has to be.
pub(super) async fn serve(
    state: &State,
    hosted: &HostedSession,
    parts: &hyper::http::request::Parts,
    body: Bytes,
) -> Result<Response<GatewayBody>, Refusal> {
    let begun = Instant::now();
    let value: Value = if parts.method == hyper::Method::POST {
        serde_json::from_slice(&body)
            .map_err(|_| Refusal::invalid("the request body is not JSON"))?
    } else {
        Value::Null
    };
    request::main_thread(parts, &value, false).map_err(Refusal::not_served)?;
    let model = state
        .sessions
        .step_model(&hosted.session_ref, &value, &parts.headers)
        .await
        .map_err(|why| Refusal::plan_unavailable(&why))?;
    let shape = match model {
        StepModel::Own => return own(step(state, hosted, parts, body, value, begun, false).await),
        StepModel::Instead(shape) => shape,
        StepModel::Trial(shape) => {
            let (parts, body, value) = match shape {
                Some(shape) => shape.put_on_request(parts, &body)?,
                None => (parts.clone(), body.clone(), value.clone()),
            };
            let answer = step(state, hosted, &parts, body, value.clone(), begun, true).await;
            let (answer, told, failure) = match answer {
                Ok(Step::Answered(_)) => return own(answer),
                // Nobody knows what became of the request, so the run stays with the new model.
                Err(refusal) if refusal.sent => {
                    state.sessions.trial_answered(&hosted.session_ref).await;
                    return Err(refusal);
                }
                // Claude Code asks again.
                Err(refusal) if refusal.retry => return Err(refusal),
                // It never went out.
                Err(refusal) => {
                    let failure = RequestFailure::Refused(refusal.run_error());
                    (Err(refusal), None, failure)
                }
                Ok(Step::TrialRefused(response, told)) => {
                    let (response, failure) = refused::of_trial(response).await?;
                    (Ok(response), Some(told), failure)
                }
            };
            let back = state
                .sessions
                .trial_refused(&hosted.session_ref, failure, &value, &parts.headers)
                .await;
            let Some(shape) = back else {
                if let Some(told) = told {
                    told.tell(state, hosted);
                }
                return answer;
            };
            shape
        }
    };
    tracing::info!(target: "claude_code", session = %hosted.session_ref, model = %shape.model,
        "a step goes out on its run's model, not on the one that Claude Code wrote it for");
    let (parts, body, value) = shape.put_on_request(parts, &body)?;
    own(step(state, hosted, &parts, body, value, begun, false).await)
}

fn own(step: Result<Step, Refusal>) -> Result<Response<GatewayBody>, Refusal> {
    step.map(|step| match step {
        Step::Answered(response) | Step::TrialRefused(response, _) => response,
    })
}

/// What a provider's answer `status` with this `body` says of the request that it refuses.
pub(super) fn failure(status: u16, body: &[u8]) -> RequestFailure {
    let body: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
    let message = body["error"]["message"]
        .as_str()
        .unwrap_or("the provider refused the request")
        .to_owned();
    let error = if crate::neutral::length_refusal::parse(&message).is_some() {
        RunError::new(
            "permanent",
            message,
            cortexkit_role_llm_runner::errors::provider_codes::CONTEXT_OVERFLOW,
        )
    } else {
        let detail = body["error"]["type"].as_str().map(str::to_owned);
        crate::runner::read::provider_status_error(status, message, detail, None)
    };
    RequestFailure::of_status(Some(status), error)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(model: &str, effort: &str) -> Value {
        json!({"model": model, "max_tokens": 64000, "thinking": {"type": "adaptive"},
            "output_config": {"effort": effort}, "stream": true, "metadata": {"user_id": "u"},
            "system": [{"type": "text", "text": "plan"}], "tools": [{"name": "t"}],
            "messages": [
                {"role": "user", "content": "go"},
                {"role": "system", "content": [], "output_config": {"effort": "high"}},
                {"role": "assistant", "content": [{"type": "tool_use", "id": "c", "name": "t", "input": {}}]},
                {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "c", "content": "1.0"}]},
                {"role": "system", "content": [], "output_config": {"effort": effort}}]})
    }

    fn headers(betas: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(BETAS, HeaderValue::from_str(betas).unwrap());
        headers
    }

    #[test]
    fn a_request_takes_the_shape_of_the_runs_own_model() {
        let shape = Shape::of(&request("opus", "high"), &headers("a,b")).unwrap();
        let mut other = request("haiku", "low");
        other["max_tokens"] = json!(8000);
        other["thinking"] = json!({"type": "enabled", "budget_tokens": 1000});
        other["temperature"] = json!(1);
        // The conversation keeps its bytes, also where another writer would choose others.
        let body = other
            .to_string()
            .replace(r#""content":"1.0""#, r#""content" : "\u0031.0""#);
        let put: Bytes = shape.put_on(body.as_bytes()).unwrap();
        assert!(std::str::from_utf8(&put)
            .unwrap()
            .contains(r#""content" : "\u0031.0""#));
        let mut want = request("opus", "high");
        want["messages"] = other["messages"].clone();
        want["messages"][4]["output_config"]["effort"] = json!("high");
        assert_eq!(serde_json::from_slice::<Value>(&put).unwrap(), want);
        let mut sent = headers("c");
        shape.put_on_headers(&mut sent);
        assert_eq!(sent, headers("a,b"));
    }

    #[test]
    fn without_a_request_of_the_runs_own_only_the_model_and_effort_change() {
        let sent = request("haiku", "low");
        let shape = Shape::from_request(&sent, &headers("a"), "opus", Some("max")).unwrap();
        let put = shape.put_on(sent.to_string().as_bytes()).unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&put).unwrap(),
            request("opus", "max")
        );
        let shape = Shape::from_request(&sent, &headers("a"), "opus", None).unwrap();
        assert_eq!(shape.effort, None);
    }

    #[test]
    fn only_a_refusal_proves_that_the_provider_did_nothing() {
        let body = br#"{"type":"error","error":{"type":"rate_limit_error","message":"limit"}}"#;
        assert!(
            matches!(failure(429, body), RequestFailure::Refused(error) if error.message == "limit")
        );
        assert!(matches!(failure(529, body), RequestFailure::Busy(_)));
        for status in [408, 500] {
            assert!(matches!(failure(status, body), RequestFailure::Unknown));
        }
        let long = br#"{"type":"error","error":{"type":"invalid_request_error","message":"prompt is too long: 250000 tokens > 200000 maximum"}}"#;
        assert!(matches!(failure(400, long),
            RequestFailure::Refused(error) if error.provider_code == "context_overflow"));
        assert!(matches!(
            failure(400, b"no json"),
            RequestFailure::Refused(_)
        ));
    }
}
