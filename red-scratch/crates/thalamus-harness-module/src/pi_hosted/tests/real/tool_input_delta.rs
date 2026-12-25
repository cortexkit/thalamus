use super::*;

const CALL: &str = "call_stream_input";
const CHUNKS: [&str; 3] = [r#"{"command":"printf "#, "SAMPLE_", r#"TOOL"}"#];

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3; loopback stand-in model"]
async fn real_pi_records_tool_input_delta() {
    let rig = rig().await;
    open_tests::name_senders(&rig.f);
    open_tests::provider(&rig.f)
        .tool_replies
        .lock()
        .unwrap()
        .insert(
            ("aft".into(), "bash".into()),
            json!({"content": [{"type": "text", "text": "SAMPLE_TOOL"}]}),
        );
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    rig.adopt(&runner, true).await;
    let options = json!({"live_ids": true});
    let mut live = runner.subscribe(&core, &options).await.unwrap();
    let turn = open_tests::went_out(
        &runner,
        &core,
        &json!({"send_id": "sample-tool-input", "prompt": "STREAM_TOOL_INPUT"}),
    )
    .await;

    let is_input = |frame: &Value| frame["event"]["type"] == "tool_input_delta";
    let mut seen = Vec::new();
    tokio::time::timeout(Duration::from_secs(20), async {
        while seen.iter().filter(|frame| is_input(frame)).count() < 2 {
            seen.extend(runner.next_events(&mut live).await.unwrap());
        }
    })
    .await
    .unwrap_or_else(|_| panic!("the held tool input did not stream: {seen:#?}"));
    let first = &seen.iter().find(|frame| is_input(frame)).unwrap()["event"];
    assert_eq!(first["tool_name"], "bash", "{first}");
    assert_eq!(first["tool_call_id"], CALL, "{first}");
    assert!(
        first["live_id"].is_string() && first.get("mid").is_none(),
        "{first}"
    );

    // The stand-in is holding the third chunk, so the snapshot must contain exactly
    // the whole prefix already sent, even though it is not yet complete JSON.
    let mut attached = runner.subscribe(&core, &options).await.unwrap();
    let attach: Vec<_> = runner
        .poll_later(&mut attached)
        .await
        .unwrap()
        .into_iter()
        .filter(|frame| frame["kind"] == "display")
        .collect();
    assert_eq!(attach.len(), 2, "{attach:#?}");
    assert_eq!(attach[0]["event"], json!({"type": "display_reset"}));
    let mut whole = first.clone();
    whole["delta"] = json!(CHUNKS[..2].concat());
    assert_eq!(attach[1]["event"], whole);
    open_tests::release_held_reply(rig.mock.1);

    let status = open_tests::run_end(&runner, &core, &turn["run_id"]).await;
    assert_eq!(status["state"], "completed", "{status}");
    tokio::time::timeout(Duration::from_secs(20), async {
        while !seen
            .iter()
            .any(|frame| frame["event"]["type"] == "run_finished")
        {
            seen.extend(runner.next_events(&mut live).await.unwrap());
        }
    })
    .await
    .unwrap_or_else(|_| panic!("the live subscription did not finish: {seen:#?}"));
    assert!(!seen
        .iter()
        .any(|frame| frame["event"]["type"] == "display_gap"));

    let started = seen
        .iter()
        .find(|frame| {
            frame["event"]["type"] == "tool_started" && frame["event"]["tool_call_id"] == CALL
        })
        .unwrap_or_else(|| panic!("no stored tool start: {seen:#?}"));
    let mid = started["event"]["mid"].as_str().unwrap();
    let live: Vec<_> = seen
        .iter()
        .filter(|frame| {
            is_input(frame) || (frame["kind"] == "control" && frame["event"]["mid"] == mid)
        })
        .collect();
    let kinds: Vec<_> = live
        .iter()
        .map(|frame| frame["event"]["type"].as_str().unwrap())
        .collect();
    assert_eq!(&kinds[..3], ["tool_input_delta"; 3], "{live:#?}");
    assert!(!kinds[3..].contains(&"tool_input_delta"), "{live:#?}");
    for kind in [
        "message_started",
        "message_finished",
        "tool_started",
        "tool_finished",
    ] {
        assert!(kinds[3..].contains(&kind), "{live:#?}");
    }
    let first = &live[0]["event"];
    let mut arguments = String::new();
    for (index, (frame, chunk)) in live.iter().zip(CHUNKS).enumerate() {
        let event = &frame["event"];
        assert_eq!(frame["kind"], "display", "{frame}");
        for key in ["part", "tool_call_id", "live_id"] {
            assert_eq!(event[key], first[key], "{event}");
        }
        if index > 0 {
            assert!(event.get("tool_name").is_none(), "{event}");
        }
        assert_eq!(event["delta"], chunk, "{event}");
        arguments.push_str(event["delta"].as_str().unwrap());
    }
    assert_eq!(arguments, started["event"]["arguments"], "{started}");

    if let Some(dir) = std::env::var_os("THALAMUS_TOOL_INPUT_DELTA_SAMPLES") {
        let dir = PathBuf::from(dir);
        std::fs::create_dir_all(&dir).unwrap();
        let sample = json!({"live": live, "attach": attach});
        let json = serde_json::to_string_pretty(&sample).unwrap();
        std::fs::write(dir.join("pi.json"), json + "\n").unwrap();
    }
    hosted.shutdown().await;
}
