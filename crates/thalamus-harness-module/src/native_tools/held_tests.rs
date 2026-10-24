use super::*;
use cortexkit_role_tool_provider::late_results::{Cursor, LateEntry, LateResultsReply};

struct Settled {
    kind: String,
}
#[async_trait]
impl Route for Settled {
    async fn request(&self, body: Value, _: Duration) -> Result<Value, Outcome> {
        if body["name"] == "late_results.ack" {
            return Ok(json!({}));
        }
        let entry = LateEntry::new(
            &self.kind,
            "reserved:prefrontal-core",
            "agent-scope",
            9,
            "reserved:thalamus-harness",
            "held-call",
            "event-1",
            100,
        )
        .with_result(json!({"content":[{"type":"text","text":"late answer"}]}));
        Ok(json!(LateResultsReply {
            entries: vec![entry],
            cursor: Cursor {
                provider_incarnation: "first".into(),
                seq: 1
            },
            more: false
        }))
    }
    async fn close(&self) {}
}

#[tokio::test]
async fn applying_each_late_kind_drops_the_held_call() {
    for (kind, expected) in [
        ("result", "late answer"),
        ("not_started", "never ran"),
        ("expired", "answer expired"),
    ] {
        let (_root, ledger) = tests::freeze_ledger();
        let lane = Lane::freeze(
            tests::FakeAft::new(1000),
            ledger,
            tests::scope(),
            &tests::selections(),
        )
        .await
        .unwrap();
        let entry = &lane.entries[0];
        entry
            .calls
            .lock()
            .await
            .insert("held-call".into(), oneshot::channel().0);
        entry.held.lock().unwrap().insert(
            "held-call".into(),
            cortexkit_role_llm_runner::run::HeldCall::new(
                "held-call",
                "read",
                "aft",
                "running",
                123,
            ),
        );
        assert_eq!(lane.held_calls()[0].held_at_ms, 123);
        let session = SessionHandle {
            id: SessionId("s".into()),
            native_id: NativeSessionId("native".into()),
            host: HostHandle {
                id: HostId("h".into()),
                harness: HarnessIdentity::Opencode,
            },
        };
        let route: Arc<dyn Route> = Arc::new(Settled { kind: kind.into() });
        let result = entry.await_held(&route, &session, "held-call").await;
        assert!(result["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains(expected));
        assert!(lane.held_calls().is_empty());
    }
}

fn tool_with_format(result_format: Option<&str>) -> CatalogTool {
    let mut tool = tests::catalog(1000)["tools"][0].clone();
    if let Some(format) = result_format {
        tool["result_format"] = json!(format);
    }
    serde_json::from_value(tool).unwrap()
}

#[test]
fn a_held_reply_holds_the_call_only_for_a_tool_result_v1_tool() {
    let reply = json!({"held":{"reason":"running"}});
    assert_eq!(
        held_reason(&tool_with_format(Some("tool-result/v1")), &reply),
        Some("running")
    );
    // Any other format, including the retired `content/v1` name and an
    // undeclared format, passes the reply through as the tool's own answer.
    for format in [Some("content/v1"), Some("other/v1"), None] {
        assert_eq!(
            held_reason(&tool_with_format(format), &reply),
            None,
            "{format:?}"
        );
    }
    // A tool-result/v1 reply without a held reason is an ordinary answer.
    assert_eq!(
        held_reason(
            &tool_with_format(Some("tool-result/v1")),
            &json!({"content":[]})
        ),
        None
    );
}
