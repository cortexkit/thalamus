use super::*;
use crate::tests::payer_refusal::{self, Replay, Shape};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2 in THALAMUS_OPENCODE2_BIN and python3; loopback stand-in model"]
async fn real_opencode2_content_refusal_keeps_the_security_subject() {
    use crate::claude_code::gateway::tests::{provider, Reply};

    let upstream = provider().await;
    let words =
        "This content was flagged for possible cybersecurity risk. Try a different request.";
    upstream.replies.lock().unwrap().push_back(Reply {
        status: 400,
        headers: vec![("content-type", "application/json".into())],
        body: serde_json::to_vec(&json!({"error":{
            "type":"invalid_request_error", "code":"cyber_policy", "message":words
        }}))
        .unwrap(),
    });
    let rig = Rig::start_configured(
        "oc2-content-refusal",
        None,
        Default::default(),
        false,
        None,
        (None, None),
        |_, providers| {
            providers["provider"]["probe"]["options"]["baseURL"] =
                json!(format!("http://{}/v1", upstream.authority));
        },
    )
    .await;
    let binding = rig.binding("ses_content_refusal");
    let status = rig.turn(&binding, json!({
        "prompt":"Observe a provider refusal.", "send_id":"content-refusal", "model":model(),
        "plan":plan(&["prefrontal-core"]),
    })).await;
    crate::tests::record_refusal("opencode2", &rig.runner, &binding, &status).await;
    let error = &status["error"];
    assert_eq!(status["state"], "error", "{status}");
    assert_eq!(error["class"], "permanent", "{status}");
    assert_eq!(error["provider_code"], "content_filter", "{status}");
    assert!(
        error["message"].as_str().unwrap().contains(words),
        "{status}"
    );
    let cause = &error["detail"]["causes"][0];
    assert_eq!(cause["code"], "content_refused", "{status}");
    assert_eq!(cause["values"]["about"], "security", "{status}");
    assert_eq!(upstream.received.lock().unwrap().len(), 1);
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN and python3; loopback Anthropic stream"]
async fn real_opencode2_records_payer_refusal_fallback() {
    for case in payer_refusal::CASES {
        replay_case(payer_refusal::NEXT_RELEASE, case).await;
    }
}

/// The same cases in the shape the released Anthropic Auth 2.18.0 reports them, with no
/// `fallback` member.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN and python3; loopback Anthropic stream"]
async fn real_opencode2_records_payer_refusal_fallback_2_18_0() {
    for case in payer_refusal::CASES {
        replay_case(payer_refusal::RELEASED_2_18_0, case).await;
    }
}

async fn replay_case(shape: Shape, case: &str) {
    let replay = Replay::start(shape, "oc2", case);
    let plugin = replay.folder.path();
    replay.reporter("oc2");
    std::fs::write(
        plugin.join("package.json"),
        r#"{"name":"payer-refusal-reporter","private":true,"type":"module","main":"./index.mjs"}"#,
    )
    .unwrap();
    let hosts = crate::opencode2::Hosts {
        plugins: vec![plugin.into()],
        ..Default::default()
    };
    let port = replay.port;
    let rig = Rig::start_configured(
        &format!("real-opencode2-payer-{case}"),
        None,
        hosts,
        true,
        None,
        (None, None),
        |root, providers| {
            std::fs::write(
                plugin.join("payer-queue-path"),
                root.join("store.db").to_str().unwrap(),
            )
            .unwrap();
            let configured = providers["provider"].as_object_mut().unwrap();
            let mut anthropic = configured.remove("claude").unwrap();
            anthropic["options"]["baseURL"] = json!(format!("http://127.0.0.1:{port}/v1"));
            configured.insert("anthropic".into(), anthropic);
            providers["enabled_providers"] = json!(["probe", "anthropic"]);
        },
    )
    .await;
    let payer = crate::payer::Payer::open_declaring(&rig.root, None, ["opencode"].into()).unwrap();
    rig.runner.enable_payer(payer.clone()).unwrap();
    let binding = rig.binding("ses_payer000002");
    for (n, turn) in replay.turns.iter().enumerate() {
        let status = rig
            .turn(
                &binding,
                json!({
                    "prompt": Replay::prompt(n), "send_id": format!("payer-{n}"),
                    "model": {"provider": "anthropic", "model": "claude-opus-5-5"},
                    "plan": plan(&["prefrontal-core"]),
                }),
            )
            .await;
        if turn["refusal"] == true {
            assert_eq!(status["finish"], "content_filter", "{case}: {status}");
        } else {
            assert_eq!(status["state"], "completed", "{case}: {status}");
        }
    }
    let native = native_of(&rig, &binding);
    let rows = replay.payer_rows(&payer, &native).await;
    let (messages, parts) = {
        let store = server_store(&rig);
        let query = |sql| -> Vec<Value> {
            store
                .prepare(sql)
                .unwrap()
                .query_map([&native], |row| row.get::<_, String>(0))
                .unwrap()
                .map(|row| serde_json::from_str(&row.unwrap()).unwrap())
                .collect()
        };
        (
            query(
                "SELECT json_object('id',id,'session_id',session_id,'type',type,'seq',seq,
                'time_created',time_created,'time_updated',time_updated,'data',json(data))
                FROM session_message WHERE session_id=?1 ORDER BY seq",
            ),
            query(
                "SELECT json_object('message_id',p.message_id,'session_id',p.session_id,
                'ordinal',p.ordinal,'type',p.type,'call_id',p.call_id,'time_created',p.time_created,
                'time_updated',p.time_updated,'data',json(p.data))
                FROM session_part AS p JOIN session_message AS m ON m.id=p.message_id
                WHERE p.session_id=?1 ORDER BY m.seq,p.ordinal",
            ),
        )
    };
    let replies: Vec<_> = messages
        .iter()
        .filter(|row| row["type"] == "assistant")
        .map(|row| {
            let tokens = &row["data"]["tokens"];
            (
                row["id"].as_str().unwrap().to_owned(),
                json!({"input":tokens["input"], "output":tokens["output"],
            "cache_read":tokens["cache"]["read"], "cache_write":tokens["cache"]["write"]}),
            )
        })
        .collect();
    rig.running.shutdown().await;
    replay.verify(&rows, &replies);
    payer_refusal::record(
        shape,
        "oc2",
        case,
        &json!({"payer_record": rows,
        "session_message": messages, "session_part": parts}),
        &[&rig.root, plugin],
    );
}
