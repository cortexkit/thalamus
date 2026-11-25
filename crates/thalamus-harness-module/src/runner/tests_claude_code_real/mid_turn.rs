use super::{entries, Rig};
use crate::claude_code::stream::prompt_text::{STEER_TAIL, STEER_WRAPPER};
use crate::runner::Binding;
use serde_json::{json, Value};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code in THALAMUS_CLAUDE_CODE_BIN, its 2.1.331 rollback in THALAMUS_CC_MID_TURN_RESUME_BIN, and python3"]
async fn real_claude_code_mid_turn_carrier_survives_resume_on_2_1_331() {
    use super::{model, plan, real_claude_version, settle};
    const WORDS: &str = "MID_TURN_BEFORE_RESUME";
    let writing = real_claude_version();
    let mut rig = Rig::start("real-claude-code-mid-turn-resume").await;
    let gateway = rig.through_gateway().await;
    let binding = rig.binding("mid-turn-resume");
    let run = rig.start_run(&binding, json!({
        "prompt":"[[script:cc-steer]] start the resume control", "send_id":"before", "model":model(), "plan":plan(),
    })).await;
    rig.wait_for_request("start the resume control").await;
    rig.wait_started(&binding, "before").await;
    rig.call(
        &binding,
        "session.send",
        json!({
            "prompt":WORDS, "send_id":"joined", "delivery":"steer",
        }),
    )
    .await;
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    rig.release("release-steer");
    let status = settle(&rig.runner, &binding, &run, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    let requests = rig.requests();
    let before = requests.last().unwrap();
    let part = assert_wire(before, writing, WORDS, 1);
    let receipt = rig
        .call(&binding, "session.send_status", json!({"send_id":"joined"}))
        .await;
    assert_read(
        &rig,
        &binding,
        &receipt,
        WORDS,
        "prefrontal-core",
        "joined",
        part,
    )
    .await;

    if writing == "2.1.332" {
        rig.config.executable = std::env::var_os("THALAMUS_CC_MID_TURN_RESUME_BIN")
            .expect("stage Claude Code 2.1.331 and set THALAMUS_CC_MID_TURN_RESUME_BIN")
            .into();
        let output = std::process::Command::new(&rig.config.executable)
            .arg("--version")
            .output()
            .unwrap();
        assert!(output.status.success());
        assert_eq!(
            String::from_utf8(output.stdout).unwrap().trim(),
            "2.1.331 (Claude Code)"
        );
    }
    drop(gateway);
    rig.restart().await;
    let _gateway = rig.through_gateway().await;
    let status = rig
        .turn(
            &binding,
            json!({
                "prompt":"[[script:plain]] turn after resume", "send_id":"after",
            }),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(status["usage"]["steps"], 1, "{status}");
    let after = rig.requests().pop().unwrap();
    let carrier = |request: &Value| {
        request["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|message| message.to_string().contains(WORDS))
            .unwrap()
            .clone()
    };
    let before = carrier(before);
    let after = carrier(&after);
    if part != 0 {
        assert_eq!(super::uncached(&before), super::uncached(&after));
    } else {
        assert_eq!(after["role"], "system", "{after}");
        assert_eq!(after["content"], before["content"][0]["text"], "{after}");
        println!(
            "MID_TURN_RESUME_CONTROL {writing}: system content array -> string; text unchanged"
        );
    }
    assert_read(
        &rig,
        &binding,
        &receipt,
        WORDS,
        "prefrontal-core",
        "joined",
        part,
    )
    .await;
}

pub(super) fn assert_wire(request: &Value, version: &str, words: &str, results: usize) -> usize {
    let messages = request["messages"].as_array().unwrap();
    let result_at = messages
        .iter()
        .rposition(|message| message["content"][0]["type"] == "tool_result")
        .unwrap_or_else(|| panic!("no tool result: {request}"));
    let result = &messages[result_at];
    assert_eq!(result["role"], "user", "{result}");
    let blocks = result["content"].as_array().unwrap();
    let wrapped = format!("{STEER_WRAPPER}{words}{STEER_TAIL}");
    match version {
        "2.1.332" => {
            assert_eq!(blocks.len(), results + 1, "{result}");
            assert_eq!(blocks[results]["type"], "text", "{result}");
            assert_eq!(blocks[results]["text"], wrapped, "{result}");
        }
        "2.1.330" | "2.1.331" => {
            assert_eq!(blocks.len(), results, "{result}");
            let carrier = &messages[result_at + 1];
            assert_eq!(carrier["role"], "system", "{carrier}");
            let content = carrier["content"]
                .as_array()
                .expect("fresh system text block");
            assert_eq!(content.len(), 1, "{carrier}");
            assert_eq!(content[0]["type"], "text", "{carrier}");
            assert_eq!(content[0]["text"], wrapped, "{carrier}");
        }
        _ => panic!("no mid-turn carrier expectation for {version}"),
    }
    for block in &blocks[..results] {
        assert_eq!(block["type"], "tool_result", "{result}");
        assert!(!block.to_string().contains(words), "{result}");
    }
    assert_eq!(
        messages
            .iter()
            .filter(|msg| msg.to_string().contains(words))
            .count(),
        1
    );
    if version == "2.1.332" {
        results
    } else {
        0
    }
}

pub(super) async fn assert_read(
    rig: &Rig,
    binding: &Binding,
    receipt: &Value,
    words: &str,
    sender: &str,
    send_id: &str,
    part: usize,
) {
    assert_eq!(receipt["delivered"]["as"], "step", "{receipt}");
    let mid = receipt["delivered"]["ref"]
        .as_str()
        .expect("landed entry id");
    let read = rig
        .call(
            binding,
            "session.read",
            json!({
                "from_ordinal": 1, "limit": 50, "include_display_facts": true,
            }),
        )
        .await;
    let raw = entries(&read);
    let entry = raw
        .iter()
        .find(|entry| entry["mid"] == mid)
        .unwrap_or_else(|| panic!("missing landed entry {mid}: {read}"));
    assert_eq!(entry["role"], "user", "{entry}");
    assert_eq!(entry["sender"], sender, "{entry}");
    assert_eq!(entry["send_id"], send_id, "{entry}");
    assert_eq!(
        entry["message"]["role"],
        if part == 0 { "system" } else { "user" },
        "{entry}"
    );
    let frames = &entry["host_frames"];
    assert_eq!(
        *frames,
        json!([{"part": part, "code":"claude_code_mid_turn", "head_bytes":52, "tail_bytes":232}]),
        "{entry}"
    );
    assert!(entry.get("host_frame").is_none(), "{entry}");
    let display = rig
        .call(
            binding,
            "session.history",
            json!({
                "from_mid": mid, "limit": 1, "form": "display",
            }),
        )
        .await;
    let displayed = entries(&display);
    let row = &displayed[0]["row"];
    assert_eq!(displayed[0]["mid"], mid, "{display}");
    assert_eq!(row["role"], "user", "{row}");
    assert_eq!(row["sender"], sender, "{row}");
    assert_eq!(row["text"], words, "{row}");
    assert_eq!(row["host_frames"], *frames, "{row}");
    assert!(row.get("host_frame").is_none(), "{row}");
    let parts = row["parts"].as_array().unwrap();
    assert_eq!(parts.len(), part + 3, "{row}");
    for result in &parts[..part] {
        assert_eq!(result["type"], "tool_result", "{row}");
    }
    assert_eq!(
        parts[part + 1],
        json!({"part":part.to_string(), "type":"text", "text":words})
    );
    for host in [&parts[part], &parts[part + 2]] {
        assert_eq!(host["host"], true, "{row}");
        assert_eq!(host["host_code"], "claude_code_mid_turn", "{row}");
    }
}
