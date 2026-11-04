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
            None,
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

/// Tool-provider's limit is 65,536 model-visible bytes, inclusive, measured as the
/// provider sent the body with its format's measure: a result over it is discarded
/// whole as a `tool_result_too_large` error that says the tool ran; a refusal over it
/// keeps its code and only loses its message.
#[test]
fn a_provider_answer_over_64_kib_is_discarded_whole() {
    let legacy = tool_with_format(None);
    let fits = Outcome::Completed {
        result: json!("x".repeat(65_536)),
    };
    assert_eq!(bounded(&legacy, fits.clone()), fits);
    let Outcome::ProviderError {
        code,
        message,
        detail,
    } = bounded(
        &legacy,
        Outcome::Completed {
            result: json!("x".repeat(65_537)),
        },
    )
    else {
        panic!("an oversized result was kept");
    };
    assert_eq!(code, "tool_result_too_large");
    assert!(message.contains("ran") && message.contains("discarded"));
    assert_eq!(
        detail,
        json!({"reason": "tool_result_too_large", "bytes": 65_537, "limit": 65_536})
    );

    // A tool-result/v1 reply counts its text parts only: an image and
    // structuredContent never reach the model, so they don't count.
    let v1 = tool_with_format(Some("tool-result/v1"));
    let with_media = Outcome::Completed {
        result: json!({"content": [
            {"type": "text", "text": "y".repeat(60_000)},
            {"type": "image", "data": "A".repeat(80_000), "mimeType": "image/png",
             "width": 1, "height": 1},
        ], "structuredContent": {"big": "z".repeat(80_000)}}),
    };
    assert_eq!(bounded(&v1, with_media.clone()), with_media);
    assert!(matches!(
        bounded(&v1, Outcome::Completed {
            result: json!({"content": [
                {"type": "text", "text": "y".repeat(40_000)},
                {"type": "text", "text": "y".repeat(40_000)},
            ]}),
        }),
        Outcome::ProviderError { code, .. } if code == "tool_result_too_large"
    ));

    let refusal = bounded(
        &v1,
        Outcome::ProviderError {
            code: "quota_exceeded".into(),
            message: "q".repeat(70_000),
            detail: json!({"kept": true}),
        },
    );
    let Outcome::ProviderError {
        code,
        message,
        detail,
    } = refusal
    else {
        panic!("a refusal stopped being a refusal");
    };
    assert_eq!(code, "quota_exceeded");
    assert!(message.len() < 1_000 && !message.contains("ran"));
    assert_eq!(detail, json!({"kept": true}));
}
