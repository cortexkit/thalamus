//! A chat moved here from another harness can hold several prompts in a row: a message with
//! several texts becomes one row for each. OpenCode's own chats never hold that.
use super::*;
use sha2::{Digest, Sha256};

const ID: &str = "ses_neighbouringprompts";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_chat_with_prompts_in_a_row_opens_and_takes_a_turn() {
    let rig = Rig::start("real-opencode2-neighbouring-prompts").await;
    let binding = rig.binding(ID);
    let texts = [
        ("user", "EARLIER-QUESTION"),
        ("assistant", "EARLIER-ANSWER"),
        ("user", "MOVED-ONE"),
        ("user", "MOVED-TWO"),
        ("user", "MOVED-THREE"),
        ("assistant", "MOVED-ANSWER"),
    ];
    let rows: Vec<Value> = texts
        .iter()
        .enumerate()
        .map(|(n, (kind, text))| {
            // A move names its rows by their content, so the ids say nothing of the order,
            // and the rows of one message were written at the same time.
            let id = format!("msg_{:x}", Sha256::digest(text));
            let at = 1_780_000_000_000u64 + if n > 2 && n < 5 { 2 } else { n as u64 };
            if *kind == "user" {
                return json!({"id":id,"sessionID":ID,"type":"user","text":text,
                    "time":{"created":at}});
            }
            json!({"id":id,"sessionID":ID,"type":"assistant","agent":"build","finish":"stop",
                "model":{"providerID":"probe","id":"probe"},"cost":0,
                "tokens":{"input":0,"output":0,"reasoning":0,"cache":{"read":0,"write":0}},
                "content":[{"type":"text","text":text}],
                "time":{"created":at,"completed":at}})
        })
        .collect();
    let folder = binding.project_root().unwrap().canonicalize().unwrap();
    moved_rows::import(&rig, ID, &folder, &rows);
    let plan = plan(&["prefrontal-core"]);
    let started = rig
        .call(
            &binding,
            "harness.host_start",
            json!({"send_id":"start","plan":plan,"model":model()}),
        )
        .await;
    assert_eq!(started["started"], true, "{started}");
    rig.call(
        &binding,
        "session.adopt",
        json!({"send_id":"adopt","plan":plan}),
    )
    .await;

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    let read = loop {
        let read = rig
            .call(
                &binding,
                "session.read",
                json!({"from_ordinal":1,"limit":20}),
            )
            .await;
        if read["messages"]
            .as_array()
            .is_some_and(|rows| rows.len() == texts.len())
        {
            break read;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the moved chat wasn't taken in: {read}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    };
    for (n, (role, text)) in texts.iter().enumerate() {
        let message = &read["messages"][n];
        assert_eq!(message["ordinal"], n + 1, "{read}");
        assert_eq!(message["role"], *role, "{read}");
        assert_eq!(message["mid"], rows[n]["id"], "{read}");
        assert!(message.to_string().contains(text), "{read}");
    }

    let status = rig
        .turn(
            &binding,
            json!({"prompt":"AFTER-THE-MOVE","send_id":"after"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");

    // The model reads every prompt once, in order.
    let request = rig
        .captured_messages()
        .into_iter()
        .map(|messages| messages.join("\n"))
        .find(|messages| messages.contains("AFTER-THE-MOVE") && messages.contains("MOVED-ANSWER"))
        .expect("the turn's request carries the moved chat");
    let mut from = 0;
    for text in texts
        .iter()
        .map(|(_, text)| *text)
        .chain(["AFTER-THE-MOVE"])
    {
        let found = request[from..]
            .find(text)
            .unwrap_or_else(|| panic!("{text} is missing or out of order: {request}"));
        from += found + text.len();
        assert_eq!(request.matches(text).count(), 1, "{text}: {request}");
    }

    // The new run starts at its own prompt, not at one of the moved ones before it.
    let read = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal":1,"limit":20}),
        )
        .await;
    let messages = read["messages"].as_array().unwrap();
    let run = messages
        .iter()
        .position(|message| message["run"]["run_id"].is_string())
        .unwrap_or_else(|| panic!("no message of the run: {read}"));
    assert_eq!(run, texts.len(), "{read}");
    assert_eq!(messages[run]["role"], "user", "{read}");
    assert!(
        messages[run].to_string().contains("AFTER-THE-MOVE"),
        "{read}"
    );

    // The display shows each moved prompt as a row of its own.
    let display = rig
        .call(
            &binding,
            "session.history",
            json!({"form":"display","limit":100}),
        )
        .await;
    let shown = display["messages"]
        .as_array()
        .or_else(|| display["rows"].as_array())
        .unwrap_or_else(|| panic!("{display}"));
    for (_, text) in texts {
        let holding = shown
            .iter()
            .filter(|row| row.to_string().contains(text))
            .count();
        assert_eq!(holding, 1, "{text}: {display}");
    }
    rig.running.shutdown().await;
}
