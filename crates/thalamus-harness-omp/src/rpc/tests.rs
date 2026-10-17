use super::*;

// Byte fixtures extracted from retained measurements; see fixtures/README.md for provenance.
const FIXTURES: &str = include_str!("../../fixtures/measured.jsonl");

#[test]
fn every_measured_fixture_decodes() {
    let decoded: Vec<_> = FIXTURES
        .lines()
        .map(|line| decode(line.as_bytes()).unwrap())
        .collect();
    assert!(matches!(decoded[0], Frame::Ready));
    assert!(matches!(
        decoded[1],
        Frame::Response {
            reply: Reply::Accepted,
            ..
        }
    ));
    let Frame::PromptResult(result) = &decoded[2] else {
        panic!("prompt result")
    };
    assert_eq!(result.status, PromptStatus::Completed);
    assert!(result.agent_invoked && result.session_settled);
    let Frame::PromptResult(result) = &decoded[3] else {
        panic!("local prompt result")
    };
    assert!(!result.agent_invoked);
    let Frame::PromptResult(result) = &decoded[4] else {
        panic!("abort result")
    };
    assert_eq!(result.status, PromptStatus::Aborted);
    assert!(matches!(decoded[5], Frame::SessionSettled));
    let Frame::Response {
        reply: Reply::Interrupted(queue),
        ..
    } = &decoded[6]
    else {
        panic!("interrupt")
    };
    assert!(queue.steering.is_empty());
    assert_eq!(queue.follow_up[0].text, "RESTORE_FOLLOW");
    assert!(queue.follow_up[0].images.is_empty());
    assert!(!queue.truncated && !queue.images_dropped);
    assert!(matches!(
        decoded[7],
        Frame::Response {
            reply: Reply::Refused(_),
            ..
        }
    ));
    assert!(matches!(decoded[8], Frame::Other(_)));
    assert!(matches!(decoded[9], Frame::MessageEnd { .. }));
    assert_eq!(decoded.len(), 10);
}

#[test]
fn state_projection_and_image_restore_are_typed() {
    let Frame::Response {
        reply: Reply::State(state),
        ..
    } = decode(include_bytes!("../../fixtures/state-projection.json")).unwrap()
    else {
        panic!("state")
    };
    assert!(state.quiescent());
    assert_eq!(state.session_id, "01a1440e-2086-70d5-969b-1875646fadbf");
    let Frame::Response {
        reply: Reply::Interrupted(queue),
        ..
    } = decode(include_bytes!("../../fixtures/source-image-restore.json")).unwrap()
    else {
        panic!("queue")
    };
    assert_eq!(queue.steering[0].images[0].mime_type, "image/png");
    assert_eq!(queue.steering[0].images[0].data, "AQID");
    assert!(queue.truncated && queue.images_dropped);
    assert!(decode(br#"{"type":"prompt_result","id":"x","status":"new","agentInvoked":true,"sessionSettled":false}"#).is_err());
    assert!(decode(
        br#"{"type":"response","command":"get_state","success":true,"id":"x","data":{}}"#
    )
    .is_err());
    assert!(decode(br#"{"type":"response","command":"prompt","id":"x"}"#).is_err());
}

#[test]
fn command_fixtures_match_the_consumed_wire_surface() {
    for (command, fixture) in [
        (Command::GetState, r#"{"id":"fixture","type":"get_state"}"#),
        (
            Command::Prompt {
                message: "BUSY_STEER".into(),
                behavior: StreamingBehavior::Steer,
            },
            r#"{"id":"fixture","type":"prompt","message":"BUSY_STEER","streamingBehavior":"steer"}"#,
        ),
        (
            Command::Prompt {
                message: "BUSY_FOLLOW".into(),
                behavior: StreamingBehavior::FollowUp,
            },
            r#"{"id":"fixture","type":"prompt","message":"BUSY_FOLLOW","streamingBehavior":"followUp"}"#,
        ),
        (
            Command::Interrupt,
            r#"{"id":"fixture","type":"abort_and_restore_queue"}"#,
        ),
    ] {
        assert_eq!(
            serde_json::from_slice::<Value>(&command.encode("fixture").unwrap()).unwrap(),
            serde_json::from_str::<Value>(fixture).unwrap()
        );
    }
}

#[tokio::test]
async fn lf_only_framing_bounds_unterminated_and_split_records() {
    use tokio::io::AsyncWriteExt;
    let (mut tx, rx) = tokio::io::duplex(32);
    let writer = tokio::spawn(async move {
        for part in [
            b"{\"type\":\"session_".as_slice(),
            b"settled\"}\r\n{\"type\":\"future\",\"text\":\"a\xe2\x80\xa8b\xe2\x80\xa9c\"}\n",
        ] {
            tx.write_all(part).await.unwrap();
        }
    });
    let mut rx = tokio::io::BufReader::new(rx);
    assert!(matches!(
        read_frame(&mut rx).await.unwrap(),
        Frame::SessionSettled
    ));
    assert!(matches!(
        read_frame(&mut rx).await.unwrap(),
        Frame::Other(_)
    ));
    writer.await.unwrap();
    assert!(read_frame(&mut rx).await.is_err());
    for bytes in [
        vec![b'x'; MAX_FRAME_BYTES + 1],
        b"{\"type\":\"session_settled\"}".to_vec(),
    ] {
        assert!(read_frame(&mut bytes.as_slice()).await.is_err());
    }
    assert!(decode(br#"{"type":"rpc_chunk","data":"e30="}"#).is_err());
    assert!(decode(b"[]").is_err());
}

#[tokio::test]
async fn one_mib_limit_is_exact_in_both_directions() {
    let prefix = b"{\"type\":\"future\",\"text\":\"";
    let mut bytes = prefix.to_vec();
    bytes.resize(MAX_FRAME_BYTES - 2, b'x');
    bytes.extend_from_slice(b"\"}");
    assert!(decode(&bytes).is_ok());
    bytes.push(b' ');
    assert!(decode(&bytes).is_err());
    let overhead = Command::Prompt {
        message: String::new(),
        behavior: StreamingBehavior::Steer,
    }
    .encode("id")
    .unwrap()
    .len()
        - 1;
    let command = |n| Command::Prompt {
        message: "x".repeat(n),
        behavior: StreamingBehavior::Steer,
    };
    assert_eq!(
        command(MAX_FRAME_BYTES - overhead)
            .encode("id")
            .unwrap()
            .len(),
        MAX_FRAME_BYTES + 1
    );
    assert!(command(MAX_FRAME_BYTES - overhead + 1)
        .encode("id")
        .is_err());
}
