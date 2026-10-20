use super::*;
use tokio::io::{duplex, AsyncBufReadExt, BufReader, DuplexStream, ReadHalf, WriteHalf};

/// The far end of the pipe, standing in for Pi: what the client wrote, and a writer for
/// what Pi says back.
struct Far {
    commands: tokio::io::Lines<BufReader<ReadHalf<DuplexStream>>>,
    stdout: WriteHalf<DuplexStream>,
}

fn pair() -> (RpcClient, Events, Far) {
    let (near, far) = duplex(1 << 16);
    let (near_read, near_write) = tokio::io::split(near);
    let (far_read, far_write) = tokio::io::split(far);
    let (client, events) = RpcClient::spawn(near_read, near_write);
    (
        client,
        events,
        Far {
            commands: BufReader::new(far_read).lines(),
            stdout: far_write,
        },
    )
}

impl Far {
    async fn command(&mut self) -> Value {
        serde_json::from_str(&self.commands.next_line().await.unwrap().unwrap()).unwrap()
    }
    async fn say(&mut self, bytes: &[u8]) {
        self.stdout.write_all(bytes).await.unwrap();
        self.stdout.flush().await.unwrap();
    }
}

const SECOND: Duration = Duration::from_secs(1);

#[tokio::test]
async fn oversized_records_with_or_without_lf_close_without_an_event() {
    for terminated in [false, true] {
        let mut bytes = b"{\"type\":\"probe\",\"text\":\"".to_vec();
        bytes.resize(MAX_RECORD_BYTES, b'x');
        bytes.extend_from_slice(b"\"}");
        if terminated {
            bytes.push(b'\n');
        }
        let (stdin, _far) = duplex(64);
        let (client, mut events) = RpcClient::spawn(std::io::Cursor::new(bytes), stdin);
        assert!(
            tokio::time::timeout(Duration::from_secs(5), events.next())
                .await
                .unwrap()
                .is_none(),
            "oversized record escaped as an event"
        );
        assert!(
            matches!(client.closed(), Some(RpcError::Protocol(_))),
            "oversize was not a protocol failure"
        );
    }
}

#[tokio::test]
async fn truncated_eof_is_protocol_failure_and_closes_stdin() {
    let (client, mut events, mut far) = pair();
    far.say(b"{\"type\":\"unfinished").await;
    far.stdout.shutdown().await.unwrap();
    assert!(tokio::time::timeout(SECOND, events.next())
        .await
        .unwrap()
        .is_none());
    assert_eq!(
        client.closed(),
        Some(RpcError::Protocol("EOF inside a record".into()))
    );
    assert!(
        tokio::time::timeout(SECOND, far.commands.next_line())
            .await
            .unwrap()
            .unwrap()
            .is_none(),
        "failed RPC kept stdin open"
    );
}

#[tokio::test]
async fn unicode_line_separators_stay_inside_one_record() {
    let (_client, mut events, mut far) = pair();
    // Raw U+2028 and U+2029 bytes inside a string, exactly as Pi writes them unescaped.
    far.say("{\"type\":\"probe\",\"text\":\"a\u{2028}b\u{2029}c\"}\n".as_bytes())
        .await;
    far.say(b"{\"type\":\"after\"}\n").await;
    let first = events
        .next()
        .await
        .expect("a Unicode separator split the record");
    assert_eq!(
        first["text"], "a\u{2028}b\u{2029}c",
        "a Unicode separator split the record"
    );
    assert_eq!(events.next().await.unwrap()["type"], "after");
}

#[tokio::test]
async fn crlf_and_split_writes_parse_as_whole_records() {
    let (_client, mut events, mut far) = pair();
    far.say(b"{\"type\":\"one\"}\r\n\r\n{\"type\":").await;
    far.say(b"\"two\",\"n\":2}\r").await;
    far.say(b"\n").await;
    assert_eq!(events.next().await.unwrap()["type"], "one");
    let two = events.next().await.unwrap();
    assert_eq!(
        (two["type"].as_str(), two["n"].as_u64()),
        (Some("two"), Some(2))
    );
}

#[tokio::test]
async fn out_of_order_responses_reach_their_own_callers() {
    let (client, _events, mut far) = pair();
    let first = tokio::spawn({
        let client = client.clone();
        async move { client.call(&Command::GetState, SECOND).await }
    });
    let first_id = far.command().await["id"].as_str().unwrap().to_owned();
    let second = tokio::spawn({
        let client = client.clone();
        async move { client.call(&Command::ClearQueue, SECOND).await }
    });
    let second_id = far.command().await["id"].as_str().unwrap().to_owned();
    assert_ne!(first_id, second_id);
    far.say(
        format!(
            "{{\"id\":\"{second_id}\",\"type\":\"response\",\"command\":\"clear_queue\",\"success\":true,\"data\":{{\"which\":2}}}}\n"
        )
        .as_bytes(),
    )
    .await;
    far.say(format!("{{\"id\":\"{first_id}\",\"type\":\"response\",\"command\":\"get_state\",\"success\":false,\"error\":\"no\"}}\n").as_bytes()).await;
    let second = second.await.unwrap().unwrap();
    assert_eq!(
        (second.command.as_str(), second.data["which"].as_u64()),
        ("clear_queue", Some(2))
    );
    let first = first.await.unwrap().unwrap();
    assert_eq!(
        (
            first.command.as_str(),
            first.success,
            first.error.as_deref()
        ),
        ("get_state", false, Some("no"))
    );
}

#[tokio::test]
async fn eof_fails_pending_calls_and_later_calls() {
    let (client, mut events, mut far) = pair();
    let pending = tokio::spawn({
        let client = client.clone();
        // A long deadline: the call must end because the pipe closed, not because it waited out.
        async move {
            client
                .call(&Command::GetState, Duration::from_secs(30))
                .await
        }
    });
    far.command().await;
    drop(far);
    let result = tokio::time::timeout(SECOND, pending)
        .await
        .expect("EOF left a pending call waiting")
        .unwrap();
    assert_eq!(result, Err(RpcError::Closed));
    assert!(events.next().await.is_none(), "event stream outlived EOF");
    assert_eq!(client.closed(), Some(RpcError::Closed));
    assert_eq!(
        client.call(&Command::GetState, SECOND).await,
        Err(RpcError::Closed)
    );
}

#[tokio::test]
async fn malformed_record_closes_the_connection() {
    let (client, _events, mut far) = pair();
    let pending = tokio::spawn({
        let client = client.clone();
        async move { client.call(&Command::Abort, Duration::from_secs(30)).await }
    });
    far.command().await;
    far.say(b"not json\n").await;
    let result = tokio::time::timeout(SECOND, pending)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(result, Err(RpcError::Protocol(_))), "{result:?}");
}

#[tokio::test]
async fn deltas_are_dropped_and_lifecycle_events_kept_in_order() {
    let (_client, mut events, mut far) = pair();
    far.say(b"{\"type\":\"agent_start\"}\n{\"type\":\"message_update\"}\n{\"type\":\"tool_execution_update\"}\n{\"type\":\"agent_settled\",\"aborted\":false}\n").await;
    assert_eq!(events.next().await.unwrap()["type"], "agent_start");
    assert_eq!(events.next().await.unwrap()["type"], "agent_settled");
}

#[tokio::test]
async fn prompt_encoding_always_carries_streaming_behavior() {
    let (client, _events, mut far) = pair();
    for behavior in [StreamingBehavior::Steer, StreamingBehavior::FollowUp] {
        let call = tokio::spawn({
            let client = client.clone();
            async move {
                client
                    .call(
                        &Command::Prompt {
                            message: "line one\nline two \u{2028} ok".into(),
                            behavior,
                        },
                        Duration::from_millis(50),
                    )
                    .await
            }
        });
        let written = far.command().await;
        assert_eq!(written["type"], "prompt");
        assert_eq!(written["message"], "line one\nline two \u{2028} ok");
        assert_eq!(
            written["streamingBehavior"],
            match behavior {
                StreamingBehavior::Steer => "steer",
                StreamingBehavior::FollowUp => "followUp",
            }
        );
        assert_eq!(call.await.unwrap(), Err(RpcError::Timeout));
    }
}
