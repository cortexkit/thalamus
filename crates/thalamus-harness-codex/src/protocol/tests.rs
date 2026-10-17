use super::*;
use std::io::Cursor;

fn initialized() -> Reader<Cursor<Vec<u8>>> {
    let mut reader = Reader::new(Cursor::new(Vec::new()));
    let request = reader
        .request(Method::Initialize, initialize_params())
        .unwrap();
    reader
        .decode(json!({"id":request["id"],"result":{"userAgent":"test/0.144.0"}}))
        .unwrap();
    reader
}
fn active() -> Reader<Cursor<Vec<u8>>> {
    let mut reader = initialized();
    reader.decode(json!({"method":"turn/started","params":{"threadId":"T","turn":{"id":"U","status":"inProgress","items":[],"itemsView":"notLoaded","error":null}}})).unwrap();
    reader
}
fn method(s: &str) -> Method {
    match s {
        "initialize" => Method::Initialize,
        "thread/start" => Method::ThreadStart,
        "turn/start" => Method::TurnStart,
        "turn/steer" => Method::TurnSteer,
        "turn/interrupt" => Method::TurnInterrupt,
        "thread/resume" => Method::ThreadResume,
        "thread/read" => Method::ThreadRead,
        _ => panic!("unknown fixture method"),
    }
}
fn replay(fixture: &str, mut reader: Reader<Cursor<Vec<u8>>>) -> Vec<Event> {
    let mut events = Vec::new();
    for line in fixture.lines() {
        let row: Value = serde_json::from_str(line).unwrap();
        let frame = row["message"].clone();
        if row["direction"] == "out" {
            events.push(reader.decode(frame).unwrap());
        } else if let Some(m) = frame["method"].as_str() {
            if m == "initialized" {
                continue;
            }
            let generated = reader.request(method(m), frame["params"].clone()).unwrap();
            assert_eq!(generated["id"], frame["id"]);
            assert_eq!(generated["method"], frame["method"]);
            assert_eq!(generated["params"], frame["params"]);
        } else {
            let id = serde_json::from_value(frame["id"].clone()).unwrap();
            let generated = reader
                .reply_to_server(&id, frame["result"].clone())
                .unwrap();
            assert_eq!(generated["result"], frame["result"]);
        }
    }
    events
}

#[test]
fn golden_start() {
    let events = replay(
        include_str!("../../fixtures/start.jsonl"),
        Reader::new(Cursor::new(Vec::new())),
    );
    assert_eq!(events.len(), 7);
    assert!(
        matches!(&events[6], Event::Notification { method, params } if method == "turn/completed" && params["turn"]["status"] == "completed")
    );
}
#[test]
fn golden_steer() {
    let events = replay(include_str!("../../fixtures/steer.jsonl"), active());
    assert!(
        matches!(&events[0], Event::Reply { method: Method::TurnSteer, result, .. } if result["turnId"] == "U")
    );
}
#[test]
fn golden_interrupt() {
    let events = replay(include_str!("../../fixtures/interrupt.jsonl"), active());
    assert!(
        matches!(&events[1], Event::Notification { params, .. } if params["turn"]["status"] == "interrupted")
    );
}
#[test]
fn golden_error() {
    let events = replay(include_str!("../../fixtures/error.jsonl"), active());
    assert!(matches!(&events[0], Event::Error { code: -32600, .. }));
    assert!(
        matches!(&events[1], Event::Notification { params, .. } if params["turn"]["status"] == "failed")
    );
}
#[test]
fn golden_reverse_requests_keep_directional_ids() {
    let mut reader = active();
    let pending = reader
        .request(
            Method::ThreadRead,
            json!({"threadId":"T","includeTurns":true}),
        )
        .unwrap();
    assert_eq!(pending["id"], 2);
    let events = replay(include_str!("../../fixtures/reverse.jsonl"), reader);
    assert_eq!(events.len(), 5);
    assert!(matches!(
        &events[0],
        Event::ServerRequest {
            id: Id::Number(2),
            kind: ReverseKind::CommandApproval,
            ..
        }
    ));
    // Independently prove an opposite-direction reply cannot consume a client ID.
    let mut reader = active();
    reader
        .request(Method::ThreadRead, json!({"threadId":"T"}))
        .unwrap();
    reader.decode(json!({"id":2,"method":"item/fileChange/requestApproval","params":{"threadId":"T","turnId":"U","itemId":"I"}})).unwrap();
    reader
        .reply_to_server(&Id::Number(2), json!({"decision":"decline"}))
        .unwrap();
    assert!(matches!(
        reader
            .decode(json!({"id":2,"result":{"thread":{"id":"T","turns":[]}}}))
            .unwrap(),
        Event::Reply {
            method: Method::ThreadRead,
            ..
        }
    ));
}
#[test]
fn version_gate_refuses_other_versions() {
    version_gate("codex-cli 0.144.0\n").unwrap();
    for version in [
        "codex-cli 0.143.0",
        "codex-cli 0.144.1",
        "codex-cli 0.144.0-beta",
        "0.144.0",
        "",
    ] {
        assert!(version_gate(version).is_err(), "accepted {version}");
    }
    assert!(Capabilities {
        experimental_api: false
    }
    .validate()
    .is_err());
    Capabilities {
        experimental_api: true,
    }
    .validate()
    .unwrap();
}
#[test]
fn steer_requires_active_turn_guard() {
    let mut reader = initialized();
    let params =
        json!({"threadId":"T","expectedTurnId":"U","input":[{"type":"text","text":"steer"}]});
    assert!(reader.request(Method::TurnSteer, params.clone()).is_err());
    let mut reader = active();
    for (key, value) in [
        ("threadId", json!("wrong-thread")),
        ("expectedTurnId", json!("stale")),
    ] {
        let mut wrong = params.clone();
        wrong[key] = value;
        assert!(reader.request(Method::TurnSteer, wrong).is_err());
    }
    let mut missing = params.clone();
    missing.as_object_mut().unwrap().remove("expectedTurnId");
    assert!(reader.request(Method::TurnSteer, missing).is_err());
    assert!(reader
        .request(
            Method::TurnStart,
            json!({"threadId":"T","input":[{"type":"text","text":"busy"}]})
        )
        .is_err());
    assert_eq!(
        reader.request(Method::TurnSteer, params).unwrap()["params"]["expectedTurnId"],
        "U"
    );
}
#[test]
fn unknown_critical_variants_and_malformed_frames_fail_closed() {
    for frame in [
        json!({"method":"turn/newTerminal","params":{}}),
        json!({"method":"thread/goal/updated","params":{"threadId":"T"}}),
        json!({"method":"thread/goal/cleared","params":{}}),
        json!({"method":"turn/completed","params":{"threadId":"T","turn":{"id":"U","status":"quiet","items":[],"itemsView":"notLoaded"}}}),
        json!({"method":"turn/completed","params":{"threadId":"T","turn":{"id":"U","status":"completed","items":[],"itemsView":"futureView"}}}),
        json!({"method":"item/completed","params":{"threadId":"T","turnId":"U","item":{"id":"I","type":"newBuiltin"}}}),
        json!({"id":1,"method":"future/approval","params":{"threadId":"T"}}),
        json!({"id":123,"result":{}}),
        json!({"id":1,"method":"item/fileChange/requestApproval","result":{},"params":{"threadId":"T"}}),
        json!({"jsonrpc":"1.0","method":"warning","params":{}}),
        json!({"method":"turn/completed","params":{"threadId":"wrong","turn":{"id":"U","status":"completed","items":[],"itemsView":"notLoaded"}}}),
    ] {
        assert!(active().decode(frame.clone()).is_err(), "accepted {frame}");
    }
}
#[test]
fn reader_bounds_and_decodes_newline_frames() {
    let bytes = b"{\"method\":\"warning\",\"params\":{}}\n".to_vec();
    let mut reader = Reader::new(Cursor::new(bytes));
    assert!(matches!(reader.read().unwrap(), Event::Notification { .. }));
    assert!(reader.read().is_err());
    let mut reader = Reader::new(Cursor::new(vec![b'x'; MAX_LINE + 1]));
    assert!(reader.read().unwrap_err().contains("limit"));
}
#[test]
fn thread_resume_read_and_compaction_subset() {
    let mut reader = initialized();
    for method in [Method::ThreadResume, Method::ThreadRead] {
        let params = if method == Method::ThreadRead {
            json!({"threadId":"T","includeTurns":true})
        } else {
            json!({"threadId":"T"})
        };
        let request = reader.request(method, params).unwrap();
        reader.decode(json!({"id":request["id"],"result":{"thread":{"id":"T","turns":[{"id":"U","status":"completed","itemsView":"full","items":[{"type":"agentMessage","id":"item-1","text":"ok"}],"error":null}]}}})).unwrap();
    }
    let request = reader
        .request(Method::Compact, json!({"threadId":"T"}))
        .unwrap();
    reader
        .decode(json!({"id":request["id"],"result":{}}))
        .unwrap();
    assert!(reader
        .request(
            Method::ThreadResume,
            json!({"threadId":"T","path":"/untrusted"})
        )
        .is_err());
}

#[test]
fn reverse_capabilities_and_decisions_are_not_open_enums() {
    let mut reader = active();
    let request = json!({"id":"r","method":"mcpServer/elicitation/request","params":{"threadId":"T","serverName":"thalamus","mode":"futureMode","message":"question"}});
    assert!(reader.decode(request).is_err());
    assert!(reader.decode(json!({"id":"r","method":"item/commandExecution/requestApproval","params":{"threadId":"T","turnId":"U","itemId":"I","availableDecisions":["acceptEverything"]}})).is_err());
    reader.decode(json!({"id":"r","method":"item/fileChange/requestApproval","params":{"threadId":"T","turnId":"U","itemId":"I"}})).unwrap();
    assert!(reader
        .reply_to_server(
            &Id::Text("r".into()),
            json!({"decision":"acceptEverything"})
        )
        .is_err());
    reader
        .reply_to_server(&Id::Text("r".into()), json!({"decision":"decline"}))
        .unwrap();
    assert!(reader
        .reply_to_server(&Id::Text("r".into()), json!({"decision":"decline"}))
        .is_err());
    assert!(reader.decode(json!({"method":"item/completed","params":{"threadId":"T","turnId":"U","item":{"type":"mcpToolCall","id":"I","status":"unknownTerminal"}}})).is_err());
    let mut reader = Reader::new(Cursor::new(Vec::<u8>::new()));
    let mut params = initialize_params();
    params["capabilities"]["requestAttestation"] = json!(true);
    assert!(reader.request(Method::Initialize, params).is_err());
}

#[test]
fn request_subset_refuses_per_thread_config_and_provider_overrides() {
    let mut reader = initialized();
    for params in [
        json!({"threadId":"T","config":{"mcp_servers":{"ambient":{"command":"poison"}}}}),
        json!({"threadId":"T","path":"/untrusted"}),
    ] {
        assert!(reader.request(Method::ThreadResume, params).is_err());
    }
    assert!(reader
        .request(
            Method::TurnStart,
            json!({"threadId":"T","modelProvider":"openai","input":[{"type":"text","text":"no"}]})
        )
        .is_err());
    let turn: Turn = serde_json::from_value(
        json!({"id":"U","status":"completed","items":[],"itemsView":"summary"}),
    )
    .unwrap();
    assert_eq!(turn.items_view, ItemsView::Summary);
}

#[test]
fn golden_resume_by_id_reads_client_ids_and_tolerates_goal_cleared() {
    let events = replay(
        include_str!("../../fixtures/resume.jsonl"),
        Reader::new(Cursor::new(Vec::new())),
    );
    assert_eq!(events.len(), 4);
    assert!(
        matches!(&events[1], Event::Reply { method: Method::ThreadResume, result, .. }
        if result["cwd"] == result["thread"]["cwd"])
    );
    assert!(
        matches!(&events[2], Event::Notification { method, params } if method == "thread/goal/cleared" && params["threadId"] == "T")
    );
    let Event::Reply { result, .. } = &events[3] else {
        panic!("thread/read reply expected");
    };
    let clients: Vec<_> = result["thread"]["turns"][0]["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|item| item["clientId"].as_str())
        .collect();
    assert_eq!(
        clients,
        [
            "00000000-0000-4000-8000-000000000001",
            "00000000-0000-4000-8000-000000000002"
        ]
    );
}
