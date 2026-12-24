//! A chat whose agent sends many megabytes of history with each request.
use super::*;

/// The renderer of a chat with a compaction provider: it bounds what the agent hears.
struct Managed;

#[async_trait::async_trait]
impl Render for Managed {
    async fn render(
        &self,
        mut request: ModelRequest,
        _class: RequestClass,
        _session: &Session,
    ) -> Result<ModelRequest, Refusal> {
        request.reported_prompt_cap = Some(500);
        Ok(request)
    }
}

/// The history of a long chat goes through, and the agent hears of a full context, so that it
/// writes its checkpoint. Google's own count still goes to billing.
#[tokio::test]
async fn a_large_history_goes_through_and_the_agent_is_told_to_shorten_it() {
    let answer = "data: {\"response\":{\"candidates\":[{\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":1000,\"totalTokenCount\":1002}}}\n\n";
    for (managed, mib, told) in [
        (true, 11, 500),
        (true, 17, history::REPORTED_TO_COMPACT),
        (false, 17, 1_000),
        (false, 65, history::REPORTED_TO_COMPACT),
    ] {
        let replies = vec![Reply::Stream {
            chunks: vec![answer],
            stays_open: false,
        }];
        let fixture = match managed {
            true => Fixture::new(replies, Managed).await,
            false => Fixture::new(replies, IdentityRender).await,
        };
        let mut request = planner();
        request["contents"][0]["parts"][0]["text"] = "x".repeat(mib << 20).into();
        let (status, body) = fixture.generate(request).await;
        assert_eq!(status, StatusCode::OK, "{mib} MiB, {managed}");
        let text = std::str::from_utf8(&body).unwrap();
        let event: Value =
            serde_json::from_str(text.trim().strip_prefix("data: ").unwrap()).unwrap();
        assert_eq!(
            event["usageMetadata"]["promptTokenCount"], told,
            "{mib} MiB, {managed}"
        );
        let rows = fixture.services.rows.lock().unwrap();
        assert_eq!(
            rows[0].usage_json.as_deref(),
            Some(r#"{"usage":{"input_tokens":1000}}"#)
        );
    }
}
