use super::{stand_in, tests_pi_history, Binding, Runner};
use cortexkit_role_llm_runner::{display, display::host_codes, read::ReadMessage};
use serde_json::{json, Value};

const BOUNDARY: &str = "cortexkit-server-fallback-v1:claude-fable-5-2|claude-opus-4-8";
const USAGE: &str = "cortexkit-server-fallback-usage-v1:synthetic";
const MID: &str = "msg_boundary";

async fn call(runner: &Runner, binding: &Binding, method: &str, params: Value) -> String {
    let body = json!({"method":method, "params":params}).to_string();
    runner.dispatch(binding, body.as_bytes()).await.unwrap()
}

fn find(page: &Value, mid: &str) -> usize {
    page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .position(|entry| entry["mid"] == mid)
        .unwrap_or_else(|| panic!("{mid} not found: {page}"))
}

fn reject_facts(entry: &Value) {
    assert!(entry.get("host_parts").is_none(), "{entry}");
    assert!(entry.get("model_fallback").is_none(), "{entry}");
}

/// Save one paired read entry and display row without page cursors or session identifiers.
fn record(profile: &str, entry: &Value, row: &Value) {
    let Some(dir) = std::env::var_os("THALAMUS_SERVER_MARKER_SAMPLE_DIR") else {
        return;
    };
    let dir = std::path::PathBuf::from(dir);
    std::fs::create_dir_all(&dir).unwrap();
    for (name, value) in [("read", entry), ("display", row)] {
        let body = serde_json::to_string_pretty(value).unwrap();
        std::fs::write(dir.join(format!("{profile}-{name}.json")), body + "\n").unwrap();
    }
}

async fn check_pages(runner: &Runner, binding: &Binding, profile: &str, provider: &str) {
    let model = |id| format!("{provider}{id}");
    let expected =
        json!({"requested":model("claude-fable-5-2"), "answered":model("claude-opus-4-8")});
    let host_facts = json!([
        {"part":"0", "host_code":host_codes::SERVER_FALLBACK},
        {"part":"3", "host_code":host_codes::SERVER_FALLBACK}
    ]);
    let read = |params| call(runner, binding, "session.read", params);
    let history = |params| call(runner, binding, "session.history", params);
    // The bytes from before the facts were served, which a reader already holds.
    runner.set_server_fallback_display(false);
    let raw_off = history(json!({})).await;
    let plain_off = read(json!({"from_ordinal":1, "limit":50})).await;
    let history_params = json!({"form":"display", "from_mid":MID, "limit":1});
    let display_off = history(history_params.clone()).await;
    let reads = || async {
        let mut pages = Vec::new();
        for media in ["inline", "descriptors", "blocks"] {
            pages.push(read(json!({"from_ordinal":1, "limit":50, "include_display_facts":true, "media":media})).await);
        }
        pages
    };
    let read_off = reads().await;
    for off in &read_off {
        let off: Value = serde_json::from_str(off).unwrap();
        reject_facts(&off["messages"][find(&off, MID)]);
    }

    runner.set_server_fallback_display(true);
    assert_eq!(history(json!({})).await, raw_off, "raw history bytes");
    assert_eq!(
        read(json!({"from_ordinal":1, "limit":50})).await,
        plain_off,
        "unopted read bytes"
    );

    let display: Value = serde_json::from_str(&history(history_params).await).unwrap();
    let shown = find(&display, MID);
    let row = &display["messages"][shown]["row"];
    // The standalone Pi journal entry has no run stamp and its row omits `model`.
    if let Some(shown_model) = row.get("model") {
        assert_eq!(*shown_model, model("claude-fable-5-2"), "{row}");
    } else {
        assert!(provider.is_empty(), "{row}");
    }
    assert_eq!(row["model_fallback"], expected, "{row}");
    let facts: Vec<_> = row["parts"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|part| part["host"] == true)
        .map(|part| json!({"part":part["part"], "host_code":part["host_code"]}))
        .collect();
    assert_eq!(json!(facts), host_facts, "{row}");

    for (mode, (on, off)) in reads().await.iter().zip(&read_off).enumerate() {
        let mut on: Value = serde_json::from_str(on).unwrap();
        let mut off: Value = serde_json::from_str(off).unwrap();
        let index = find(&on, MID);
        let entry = &mut on["messages"][index];
        assert_eq!(entry["host_parts"], host_facts, "{entry}");
        assert_eq!(entry["model_fallback"], expected, "{entry}");
        let typed: ReadMessage = serde_json::from_value(entry.clone()).unwrap();
        let projected = display::project(profile, &entry["message"], None).unwrap();
        let keys: Vec<_> = projected.parts.iter().map(|part| part.part()).collect();
        typed.check_host_parts(&projected.role, &keys).unwrap();
        typed.check_model_fallback(&projected.role).unwrap();
        if mode == 0 {
            record(profile, entry, row);
        }
        let entry = entry.as_object_mut().unwrap();
        entry.remove("host_parts");
        entry.remove("model_fallback");
        // The model that answered wrote the reply. Without the markers, the one asked for is
        // all that is known.
        let wrote = entry.remove("reply_model").unwrap();
        let answered = expected["answered"].as_str().unwrap();
        assert_eq!(wrote["model"], answered.rsplit('/').next().unwrap());
        let asked = off["messages"][index].as_object_mut().unwrap();
        assert_ne!(asked.remove("reply_model").unwrap(), wrote);
        assert_eq!(
            on, off,
            "all other fields, including body and digests, are unchanged"
        );
    }

    let mut display_only_old_facts = display;
    let row = &mut display_only_old_facts["messages"][shown]["row"];
    row.as_object_mut().unwrap().remove("model_fallback");
    for part in row["parts"].as_array_mut().unwrap() {
        let part = part.as_object_mut().unwrap();
        part.remove("host");
        part.remove("host_code");
    }
    assert_eq!(
        display_only_old_facts,
        serde_json::from_str::<Value>(&display_off).unwrap()
    );
    runner.set_server_fallback_display(false);
    assert_eq!(reads().await, read_off, "off again: identical read bytes");
    assert_eq!(
        history(json!({"form":"display", "from_mid":MID, "limit":1})).await,
        display_off
    );
}

#[tokio::test]
async fn server_fallback_markers_on_opencode_read_and_display_pages() {
    let f = stand_in::fixture();
    let owner = stand_in::owner();
    f.call(
        &owner,
        "session.send",
        json!({"prompt":"Start", "send_id":"start",
        "model":{"provider":"anthropic", "model":"claude-fable-5-2"}}),
    )
    .await
    .unwrap();
    let reference = owner.session_ref().unwrap();
    f.handover_finished(&reference).await;
    let host = f.host.only();
    f.host.sessions.lock().unwrap().get_mut(&host).unwrap().rows.push(json!({
        "id":MID, "type":"assistant", "time":{"created":1000001, "completed":1000002},
        "model":{"providerID":"anthropic", "id":"claude-fable-5-2"}, "finish":"stop",
        "content":[
            {"type":"reasoning", "text":"\u{2060}", "native":{"signature":BOUNDARY}},
            {"type":"reasoning", "text":"Ordinary thinking.", "native":{"signature":"ordinary"}},
            {"type":"text", "text":"Synthetic reply."},
            {"type":"reasoning", "text":"\u{2060}\u{2060}", "native":{"signature":USAGE}}
        ]
    }));
    f.observe(&reference).await;
    check_pages(&f.runner, &owner, "opencode-v2", "anthropic/").await;
}

#[tokio::test]
async fn server_fallback_markers_on_pi_read_and_display_pages() {
    let rows = vec![
        json!({"type":"message", "id":"e0", "parentId":null,
            "timestamp":"2026-10-31T10:00:00.000Z",
            "message":{"role":"user", "content":[{"type":"text", "text":"Start"}]}}),
        json!({"type":"message", "id":MID, "parentId":"e0",
            "timestamp":"2026-10-31T10:00:01.000Z", "message":{
                "role":"assistant", "stopReason":"stop", "provider":"anthropic", "model":"claude-fable-5-2",
                "content":[
                    {"type":"thinking", "thinking":"\u{2060}", "thinkingSignature":BOUNDARY},
                    {"type":"thinking", "thinking":"Ordinary thinking.", "thinkingSignature":"ordinary"},
                    {"type":"text", "text":"Synthetic reply."},
                    {"type":"thinking", "thinking":"\u{2060}\u{2060}", "thinkingSignature":USAGE}
                ]
            }
        }),
    ];
    let rig = tests_pi_history::Rig::journal(rows, None).await;
    let (runner, binding) = rig.reader();
    check_pages(runner, binding, "pi", "").await;
}
