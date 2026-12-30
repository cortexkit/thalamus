use super::*;

#[tokio::test]
async fn personal_pi_tool_display_only_accompanies_the_live_answer() {
    let root = crate::tests::module_data_dir();
    let app = tempfile::tempdir().unwrap();
    let sessions = app.path().join("sessions");
    std::fs::create_dir(&sessions).unwrap();
    config(root.path(), true);
    let extension: crate::module_secrets::test_daemon::Extension = Arc::new(|_, body| {
        Some(match body["op"].as_str() {
            Some("server.describe") => json!({
                "op":"server.describe","protocol_ver":2,"subc_ops":["route.open","catalog.list","catalog.watch"],
                "capabilities":[crate::personal::SCOPE_CAPABILITY, subc_protocol::scope::FLOW_SCOPES_CAPABILITY],"connected_clients":1,
            }),
            Some("catalog.list") => {
                json!({"op":"catalog.list","generation":1,"subc_ops":[],"catalog_complete":true,
                "modules":[{"module_id":"aft","state":"running","roles":[],"control_ops":[],
                    "capabilities":{"provides":["tool-provider/v1",crate::personal::SCOPE_CAPABILITY],"requires":[],"must_never_reach":[]}}]})
            }
            Some("route.open") if body["target"]["module_id"] == "aft" => {
                assert_eq!(body["identity"]["harness"], "pi");
                assert!(body["consumer_capabilities"]
                    .as_array()
                    .unwrap()
                    .contains(&json!("harness-display/v1")));
                json!({"op":"route.open","route_channel":7,"route_epoch":1})
            }
            Some("route.close") => json!({"op":"route.close"}),
            _ if body["name"] == "tool.catalog" => {
                json!({"generation":"display-fixture","catalog_digest":"display-fixture",
                "tools":[{"name":"read","description":"Read a note","semantics":1,"schema_digest":"a".repeat(64),
                    "capabilities":["code.read/v1"],"input_schema":{"type":"object"},
                    "_meta":{"cortexkit/harness-display":{"output_schema":{"type":"string"}}}}]})
            }
            _ if body["name"] == "read" => {
                let mut reply =
                    json!({"content":[{"type":"text","text":"model sees the same text"}]});
                if body["arguments"]["display"] == true {
                    reply["_meta"] = json!({"cortexkit/harness-display":{"details":{"path":"display-only"},"structured":"script-only"}});
                }
                reply
            }
            _ if body["name"].is_string() => json!({}),
            _ => return None,
        })
    });
    let mut daemon = Daemon::start_with_sdk(
        root.path(),
        &[crate::personal::SCOPE_CAPABILITY],
        Some(extension),
    )
    .await;
    let (ty, answer) = daemon
        .ask(
            0,
            json!({"op":"route.bind","route_channel":7,"epoch":1,
        "principal":subc_protocol::Principal::Direct,"confined":"no",
        "identity":{"harness":"pi","session":"own-app-pi"},
        "target":{"kind":"management_surface","module_id":crate::MODULE_ID}}),
        )
        .await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    let (ty, answer) = daemon
        .ask(
            7,
            json!({"method":"personal.attach","params":{
        "format":1,"app":{"harness":"pi","version":"1.12.0"},"plugin":"1","folder":app.path(),
        "store":{"config":app.path(),"sessions":sessions}}}),
        )
        .await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    let (ty, answer) = daemon.ask(7, chat("personal.open")).await;
    assert_eq!(ty, FrameType::Response, "{answer}");

    let tools = json!({"method":"personal.exchange","params":{"path":"/own/tools","body":{}}});
    let (_, offered) = daemon.ask(7, tools).await;
    assert_eq!(
        offered["result"]["tools"][0]["output_schema"],
        json!({"type":"string"}),
        "{offered}"
    );

    let mut results = Vec::new();
    for (key, display) in [("plain", false), ("display", true)] {
        let execute = json!({"method":"personal.exchange","params":{"path":"/own/tools/execute","body":{
            "session_id":"chat","call_id":key,"call_key":key,"tool":"read","args":{"display":display}}}});
        let wait = json!({"method":"personal.exchange","params":{"path":"/own/tools/wait","body":{
            "session_id":"chat","call_id":key,"call_key":key}}});
        let (ty, mut answer) = daemon.ask(7, execute.clone()).await;
        assert_eq!(ty, FrameType::Response, "{answer}");
        for _ in 0..5 {
            if answer["result"]["pending"] != true {
                break;
            }
            let (ty, reply) = daemon.ask(7, wait.clone()).await;
            assert_eq!(ty, FrameType::Response, "{reply}");
            answer = reply;
        }
        assert_eq!(
            answer["result"]["result"]["outcome"], "completed",
            "{answer}"
        );
        assert_eq!(
            answer["result"].get("details"),
            display.then(|| json!({"path":"display-only"})).as_ref()
        );
        assert_eq!(
            answer["result"].get("structured"),
            display.then(|| json!("script-only")).as_ref()
        );
        results.push(answer["result"]["result"].clone());
        for request in [execute, wait] {
            let (_, replay) = daemon.ask(7, request).await;
            assert!(replay["result"].get("details").is_none(), "{replay}");
            assert!(replay["result"].get("structured").is_none(), "{replay}");
            assert_eq!(replay["result"]["result"], answer["result"]["result"]);
        }
    }
    assert_eq!(results[0], results[1]);
    let db = rusqlite::Connection::open(root.path().join("personal/personal.db")).unwrap();
    let read = |key| -> String {
        db.query_row(
            "SELECT outcome FROM harness_runner_tool_call WHERE call_key=?1",
            [key],
            |row| row.get(0),
        )
        .unwrap()
    };
    assert_eq!(read("plain"), read("display"));
    assert!(!read("display").contains("-only"));
    drop(db);
    daemon.end().await;
}
