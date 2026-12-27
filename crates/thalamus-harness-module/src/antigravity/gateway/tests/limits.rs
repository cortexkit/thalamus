//! What a session's send allows, at the gateway: the length of a reply, a reply Google ended
//! at that length, and the tools of a session started without any.
use super::*;
use crate::antigravity::gateway::history::{HistoryRender, Step};
use crate::antigravity::gateway::services::Compaction;

const TITLE: &str = "You are a conversation title generator. Return a title.";
const CHECKPOINT: &str =
    "You have been working on the task described above but have not yet completed it. Sum up.";

/// The gateway's view of a session whose send named limits.
#[derive(Default)]
struct Allowed {
    /// The output limit answered to each question in turn; the last one stays.
    output: Mutex<VecDeque<Result<Option<u64>, String>>>,
    temperature: Option<f64>,
    tools: Option<Result<Option<Vec<String>>, String>>,
    services: Mutex<Option<Arc<Services>>>,
}

#[async_trait]
impl Compaction for Allowed {
    async fn output_limit(&self, _: &Session) -> Result<Option<u64>, String> {
        // Routing names its own limit only with the account.
        let services = self.services.lock().unwrap().clone().unwrap();
        assert!(!services.choices.lock().unwrap().is_empty(), "asked early");
        let mut output = self.output.lock().unwrap();
        if output.len() > 1 {
            return output.pop_front().unwrap();
        }
        output.front().cloned().unwrap_or(Ok(None))
    }

    async fn temperature(&self, _: &Session) -> Result<Option<f64>, String> {
        Ok(self.temperature)
    }

    async fn only_tools(&self, _: &Session) -> Result<Option<Vec<String>>, String> {
        self.tools.clone().unwrap_or(Ok(None))
    }

    async fn manages(&self, _: &Session) -> Result<bool, String> {
        Ok(false)
    }

    async fn keep_steps(&self, _: &Session, _: i64) -> Result<(), String> {
        Ok(())
    }

    async fn step(
        &self,
        _: &Session,
        _: crate::runner::ThinkingMode,
    ) -> Result<Option<StepPlan>, String> {
        Ok(None)
    }

    async fn steps_after(&self, _: &Session, _: i64) -> Result<Vec<Step>, String> {
        Ok(Vec::new())
    }

    async fn render_failed(&self, _: &Session, _: u64, _: &str, _: &str) -> bool {
        false
    }

    async fn tail_steps(&self, _: &Session, _: usize) -> Result<Vec<Step>, String> {
        Ok(Vec::new())
    }

    async fn restore_checkpoint(
        &self,
        _: &Session,
        _: &mut Vec<Value>,
        _: Option<i64>,
    ) -> Result<(), String> {
        Ok(())
    }

    async fn refused(&self, _: &Session, _: &str) {}
}

async fn fixture(replies: Vec<Reply>, allowed: Allowed) -> Fixture {
    let allowed = Arc::new(allowed);
    Fixture::with_deps(replies, |address, services| {
        *allowed.services.lock().unwrap() = Some(services.clone());
        deps(address, services, HistoryRender::new(allowed.clone()))
    })
    .await
}

fn limited(output: impl IntoIterator<Item = Result<Option<u64>, String>>) -> Allowed {
    Allowed {
        output: Mutex::new(output.into_iter().collect()),
        ..Allowed::default()
    }
}

fn request(prompt: &str, system: &str) -> Value {
    json!({
        "contents": [{"role": "user", "parts": [{"text": prompt}]}],
        "systemInstruction": {"parts": [{"text": system}]},
        "generationConfig": {"maxOutputTokens": 65_536, "thinkingConfig": {"thinkingLevel": "HIGH"}},
    })
}

fn with_tools(mut request: Value) -> Value {
    request["tools"] = json!([{"functionDeclarations": [
        {"name": "manage_task"}, {"name": "list_resources"}, {"name": "read_resource"},
        {"name": "mcp_thalamus_echo"}, {"name": "mcp_thalamus_submit_result"}]}]);
    request["toolConfig"] = json!({"functionCallingConfig": {"mode": "AUTO"}});
    request
}

/// The request bodies the upstream got.
fn sent(fixture: &Fixture) -> Vec<Value> {
    let seen = fixture.upstream.seen.lock().unwrap();
    seen.iter().map(|(_, body)| body["input"].clone()).collect()
}

#[tokio::test]
async fn a_planner_request_goes_out_with_the_lowest_output_limit() {
    for (limit, expected) in [(None, 65_536), (Some(300), 300), (Some(100_000), 65_536)] {
        let fixture = fixture(vec![success()], limited([Ok(limit)])).await;
        let (status, _) = fixture.generate(request("Go.", "A plan.")).await;
        assert_eq!(status, StatusCode::OK);
        let mut body = request("Go.", "A plan.");
        body["generationConfig"]["maxOutputTokens"] = json!(expected);
        assert_eq!(sent(&fixture), [body], "{limit:?}");
    }
    // The requests the agent makes for itself are not the run's replies.
    for (prompt, system) in [("Go.", TITLE), (CHECKPOINT, "A plan.")] {
        let fixture = fixture(vec![success()], limited([Ok(Some(300))])).await;
        let (status, _) = fixture.generate(request(prompt, system)).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(sent(&fixture), [request(prompt, system)]);
    }
}

/// The run's temperature goes into its own requests, and not into those that the agent makes
/// for itself.
#[tokio::test]
async fn a_planner_request_goes_out_with_the_runs_temperature() {
    let warm = |temperature| Allowed {
        temperature,
        ..Allowed::default()
    };
    for (temperature, prompt, system, expected) in [
        (None, "Go.", "A plan.", None),
        (Some(0.2), "Go.", "A plan.", Some(0.2)),
        (Some(0.2), "Go.", TITLE, None),
        (Some(0.2), CHECKPOINT, "A plan.", None),
    ] {
        let fixture = fixture(vec![success()], warm(temperature)).await;
        let (status, _) = fixture.generate(request(prompt, system)).await;
        assert_eq!(status, StatusCode::OK);
        let mut body = request(prompt, system);
        if let Some(expected) = expected {
            body["generationConfig"]["temperature"] = json!(expected);
        }
        assert_eq!(sent(&fixture), [body], "{temperature:?} {prompt}");
    }
}

/// Routing names a limit with each account, so the next account's holds for the request that
/// is sent again on it.
#[tokio::test]
async fn a_request_sent_again_on_another_account_takes_that_accounts_limit() {
    let refused = error(StatusCode::TOO_MANY_REQUESTS, "QUOTA_EXHAUSTED");
    let fixture = fixture(
        vec![refused, success()],
        limited([Ok(Some(9_000)), Ok(Some(500))]),
    )
    .await;
    fixture
        .services
        .continued
        .lock()
        .unwrap()
        .push_back(Account {
            account_id: "next".into(),
            credential_id: "next".into(),
            paid_credits: false,
        });
    let (status, _) = fixture.generate(request("Go.", "A plan.")).await;
    assert_eq!(status, StatusCode::OK);
    let limits: Vec<_> = sent(&fixture)
        .iter()
        .map(|body| body["generationConfig"]["maxOutputTokens"].clone())
        .collect();
    assert_eq!(limits, [9_000, 500]);
}

#[tokio::test]
async fn a_request_whose_limits_cant_be_read_is_not_sent() {
    let unread = "the store is busy".to_owned();
    for allowed in [
        limited([Err(unread.clone())]),
        Allowed {
            tools: Some(Err(unread.clone())),
            ..Allowed::default()
        },
    ] {
        let fixture = fixture(vec![success()], allowed).await;
        let (status, _) = fixture.generate(request("Go.", "A plan.")).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(sent(&fixture).is_empty());
    }
}

#[tokio::test]
async fn a_session_without_tools_sends_none_in_any_request() {
    let without = |names: &[&str]| Allowed {
        tools: Some(Ok(Some(
            names.iter().map(|&name| name.to_owned()).collect(),
        ))),
        ..Allowed::default()
    };
    for (prompt, system) in [("Go.", "A plan."), (CHECKPOINT, "A plan."), ("Go.", TITLE)] {
        // The agent's title request never has any.
        let body = if system == TITLE {
            request(prompt, system)
        } else {
            with_tools(request(prompt, system))
        };
        let fixture = fixture(vec![success()], without(&[])).await;
        fixture.generate(body).await;
        assert_eq!(sent(&fixture), [request(prompt, system)], "{prompt}");
    }
    // A run that hands in its output with a tool is offered that one.
    let fixture = fixture(vec![success()], without(&["submit_result"])).await;
    fixture
        .generate(with_tools(request("Go.", "A plan.")))
        .await;
    assert_eq!(
        sent(&fixture)[0]["tools"],
        json!([{"functionDeclarations": [{"name": "mcp_thalamus_submit_result"}]}])
    );
}

#[tokio::test]
async fn any_other_session_keeps_its_tools() {
    let fixture = fixture(vec![success()], Allowed::default()).await;
    let body = with_tools(request("Go.", "A plan."));
    fixture.generate(body.clone()).await;
    assert_eq!(sent(&fixture), [body]);
}

/// Only the reply to a planner request is kept for the chat. The agent's own requests get
/// Google's reason, as before.
#[tokio::test]
async fn the_agent_reads_a_cut_planner_reply_as_ended() {
    let cut = || {
        Reply::Stream {
        chunks: vec![
            "data: {\"response\":{\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"Half\"}]}}]}}\n\n",
            "data: {\"response\":{\"candidates\":[{\"finishReason\":\"MAX_TOKENS\"}]}}\n\n",
        ],
        stays_open: false,
    }
    };
    for (prompt, system, reason) in [
        ("Go.", "A plan.", "STOP"),
        ("Go.", TITLE, "MAX_TOKENS"),
        (CHECKPOINT, "A plan.", "MAX_TOKENS"),
    ] {
        let fixture = fixture(vec![cut()], Allowed::default()).await;
        let (_, read) = fixture.generate(request(prompt, system)).await;
        let read = String::from_utf8(read.to_vec()).unwrap();
        assert!(
            read.contains(&format!("\"finishReason\":\"{reason}\"")),
            "{read}"
        );
    }
}
