//! A tool call that comes while the real daemon restarts its provider, through the same
//! lane, SDK and daemon refusals a session's calls use.
use super::*;
use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
use std::{path::Path, sync::Arc};
use thalamus_harness::contract::{
    HarnessIdentity, HostHandle, HostId, NativeSessionId, SessionHandle, SessionId,
};
use thalamus_harness_module::{
    management::{SessionScope, SharedLedger},
    native_tools::{
        Lane, NoticeSender, NoticeTarget, Outcome, ProviderNotice, Selection, SessionBind, Stop,
        SubcProvider,
    },
};

struct NoNotices;
#[async_trait::async_trait]
impl NoticeSender for NoNotices {
    async fn send(&self, _: &str, _: &ProviderNotice) -> bool {
        false
    }
}

fn ledger(folder: &Path) -> SharedLedger {
    scratch::create_private_dir_all(folder).unwrap();
    let ack = subc_protocol::ModuleHelloAckBody {
        negotiated_ver: subc_protocol::PROTOCOL_VERSION,
        subc_ops: vec![],
        subc_capabilities: vec![],
        machine_id: None,
        resume_token: None,
        storage: Some(
            serde_json::to_value(StorageDescriptor {
                module_id: MODULE_ID.into(),
                storage_namespace: "default".into(),
                isolation: Isolation::Module,
                backend: StorageBackend::Sqlite {
                    path: folder.join("store.db").display().to_string(),
                },
            })
            .unwrap(),
        ),
    };
    thalamus_harness_module::wire::open_ledger(&ack).unwrap().1
}

fn call(
    lane: &Arc<Lane>,
    key: &'static str,
    path: &'static str,
) -> tokio::task::JoinHandle<Outcome> {
    let lane = lane.clone();
    tokio::spawn(async move {
        let session = SessionHandle {
            id: SessionId("restart".into()),
            native_id: NativeSessionId("restart".into()),
            host: HostHandle {
                id: HostId("host".into()),
                harness: HarnessIdentity::Opencode2,
            },
        };
        let target = NoticeTarget::Runner(Arc::new(NoNotices));
        lane.execute(target, session, "read", key, json!({"filePath":path}))
            .await
    })
}

fn text(outcome: &Outcome) -> &str {
    match outcome {
        Outcome::Completed { result } => result["content"][0]["text"].as_str().unwrap(),
        other => panic!("the call didn't complete: {other:?}"),
    }
}

struct Rig {
    _daemon: Daemon,
    dir: tempfile::TempDir,
    connection: std::path::PathBuf,
    hold: std::path::PathBuf,
}

// Run with nextest so the credentials set in one test's environment reach no other test.
async fn rig(questions: bool) -> Rig {
    let dir = tempfile::Builder::new().prefix("th-t-").tempdir().unwrap();
    let rig = dir.path();
    let daemon = ckdev_binary(pinned_daemon::build_ck_subc());
    let fixture = ckdev_binary(env!("CARGO_BIN_EXE_harness-native-fixture"));
    let home = rig.join("config");
    let (config, runtime, data) = (
        home.join("cortexkit"),
        rig.join("runtime"),
        rig.join("data"),
    );
    for path in [&config, &runtime, &data] {
        scratch::create_private_dir_all(path).unwrap();
    }
    let (owner, hold) = (rig.join("owner.json"), rig.join("hold"));
    let module = |evidence: &Path| {
        // The fixture ignores a drain, so don't wait for one to finish.
        json!({"program":fixture,"reserved":true,"drain_timeout_ms":500,
            "env":{"FIXTURE_EVIDENCE":evidence,"FIXTURE_HOLD":hold,"FIXTURE_QUESTIONS":if questions {"1"} else {"0"}}})
    };
    std::fs::write(
        config.join("subc.jsonc"),
        json!({"version":1,"storage":{"backend":"sqlite","data_home":data},"modules":{
            "aft":module(&rig.join("aft.log")), "prefrontal-core":module(&owner)}})
        .to_string(),
    )
    .unwrap();
    let mut command = Command::new(daemon);
    command.process_group(0);
    command
        .env("XDG_CONFIG_HOME", &home)
        .env("XDG_RUNTIME_DIR", &runtime)
        .env("XDG_DATA_HOME", &data)
        .env("SUBC_PORT", "0")
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit());
    set_test_child_umask(&mut command);
    let daemon = Daemon {
        child: command.spawn().unwrap(),
    };
    let connection_path = runtime.join("subc-connection.json");
    wait_for_file(&connection_path).await;
    let owner = wait_json(&owner, |body| body["consumer_identity"].is_object()).await;
    // The scope's owner may open routes under its own scope. Set after the daemon started,
    // so that no child of this test inherits it.
    let identity = &owner["consumer_identity"];
    std::env::set_var("SUBC_MODULE_ID", identity["module_id"].as_str().unwrap());
    std::env::set_var(
        "SUBC_LAUNCH_NONCE",
        identity["launch_nonce"].as_str().unwrap(),
    );
    Rig {
        _daemon: daemon,
        dir,
        connection: connection_path,
        hold,
    }
}

async fn lane(rig: &Rig, provider: &Arc<SubcProvider>) -> Arc<Lane> {
    let selection: Selection =
        serde_json::from_value(json!({"module_id":"aft","allow":["read"]})).unwrap();
    let scope: SessionScope = serde_json::from_value(
        json!({"owner":"reserved:prefrontal-core","ref":"carrier","epoch":1}),
    )
    .unwrap();
    let ledger = ledger(
        &rig.dir
            .path()
            .join(format!("ledger-{}", uuid::Uuid::new_v4().simple())),
    );
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        // `aft` may still be starting.
        match Lane::freeze(
            provider.clone(),
            ledger.clone(),
            scope.clone(),
            std::slice::from_ref(&selection),
            SessionBind::new("opencode2", "restart"),
        )
        .await
        {
            Ok(lane) => return lane,
            Err(error) => assert!(Instant::now() < deadline, "no lane: {error:?}"),
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test]
#[ignore = "requires THALAMUS_SUBCONSCIOUS_ROOT at the pinned test daemon revision"]
async fn real_daemon_a_call_during_its_providers_restart_returns_the_result() {
    let rig = rig(false).await;
    let hold = rig.hold.as_path();
    let provider = SubcProvider::with_upgrade(rig.connection.clone(), Default::default());
    let lane = lane(&rig, &provider).await;
    // This call leaves its route in the lane, as a session's earlier calls do.
    assert_eq!(
        text(&call(&lane, "before", "x").await.unwrap()),
        "SCOPED_OWNER_EXECUTED"
    );

    let connection = connection_file::read(&rig.connection).unwrap();
    let endpoint = &connection.endpoints[0];
    let mut control = TcpStream::connect((endpoint.host.as_str(), endpoint.port))
        .await
        .unwrap();
    authenticate_client(&mut control, &connection, Duration::from_secs(2))
        .await
        .unwrap();
    // The new process waits before it registers, so the call certainly comes meanwhile.
    std::fs::write(hold, b"").unwrap();
    let restart = tokio::spawn(async move {
        let request = json!({"op":"supervisor.restart","module_id":"aft"});
        rpc(&mut control, 0, 0, 1, request).await;
        control
    });
    wait_for_file(&hold.with_extension("held")).await;
    let during = call(&lane, "during", "x");
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(!during.is_finished(), "{:?}", during.await);
    std::fs::remove_file(hold).unwrap();
    let outcome = timeout(Duration::from_secs(60), during)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(text(&outcome), "SCOPED_OWNER_EXECUTED");
    let mut control = restart.await.unwrap();

    // Switched off, it doesn't come back by itself: the call fails at once.
    let disable = json!({"op":"supervisor.set_enabled","module_id":"aft","enabled":false});
    rpc(&mut control, 0, 0, 2, disable).await;
    let outcome = timeout(Duration::from_secs(10), call(&lane, "off", "x"))
        .await
        .expect("a call of a switched-off provider waited")
        .unwrap();
    assert_eq!(
        json!(outcome),
        json!({"outcome":"provider_unavailable","provider":"aft",
            "message":"provider_unavailable: aft"})
    );
}

#[tokio::test]
#[ignore = "requires THALAMUS_SUBCONSCIOUS_BIN with scope-personal/v1"]
async fn real_daemon_personal_question_round_trip() {
    let rig = rig(true).await;
    let personal = SubcProvider::personal(rig.connection.clone(), Default::default());
    let personal_lane = lane(&rig, &personal).await;
    let questions = personal.questions().unwrap();

    assert_eq!(
        text(&call(&personal_lane, "plain-read", "x").await.unwrap()),
        "SCOPED_OWNER_EXECUTED"
    );
    let meta = "cortexkit/harness-permission";
    let expected = [
        json!({"result":{"action":"accept","content":{"decision":"allow"},"_meta":{meta:{"version":1,"outcome":"allowed"}}}}),
        json!({"result":{"action":"decline","_meta":{meta:{"version":1,"outcome":"denied_by_rule"}}}}),
        json!({"result":{"action":"decline","_meta":{meta:{"version":1,"outcome":"rejected","message":"do not change that line"}}}}),
        json!({"result":{"action":"cancel","_meta":{meta:{"version":1,"outcome":"cancelled"}}}}),
        json!({"result":{"action":"cancel","_meta":{meta:{"version":1,"outcome":"unavailable"}}}}),
    ];
    let decisions = [
        ("allowed", None),
        ("denied_by_rule", None),
        ("rejected", Some("do not change that line")),
        ("cancelled", None),
        ("unavailable", None),
    ];
    for (key, from, until) in [
        ("allow", 0, 1),
        ("rule", 1, 2),
        ("feedback", 2, 3),
        ("two", 3, 5),
    ] {
        let reply = call(
            &personal_lane,
            key,
            if until - from == 1 {
                "question"
            } else {
                "questions"
            },
        );
        let mut previous = Value::Null;
        for &(outcome, message) in &decisions[from..until] {
            let question = timeout(Duration::from_secs(5), questions.wait("carrier", key))
                .await
                .expect("provider's question was not delivered");
            assert_ne!(question["id"], previous);
            assert_eq!(question["permission"], "edit");
            assert_eq!(question["patterns"], json!(["src/a.rs"]));
            assert!(question.get("in_reply_to").is_none());
            assert!(question.get("call_key").is_none());
            previous = question["id"].clone();
            let mut answer = json!({"question": previous, "outcome": outcome});
            if let Some(message) = message {
                answer["message"] = json!(message);
            }
            questions.answer(
                "carrier",
                key,
                serde_json::from_value(answer.clone()).unwrap(),
            );
            // A retransmitted wait must not answer the provider's next question.
            questions.answer("carrier", key, serde_json::from_value(answer).unwrap());
        }
        let outcome = timeout(Duration::from_secs(5), reply)
            .await
            .unwrap()
            .unwrap();
        let answers: Vec<Value> = serde_json::from_str(text(&outcome)).unwrap();
        assert_eq!(answers, expected[from..until]);
    }

    let pulled_back = call(&personal_lane, "pulled-back", "question");
    let question = timeout(
        Duration::from_secs(5),
        questions.wait("carrier", "pulled-back"),
    )
    .await
    .unwrap();
    let withdrawn = questions.wait_changed("carrier", "pulled-back", question["id"].as_str());
    tokio::pin!(withdrawn);
    assert!(futures_util::poll!(&mut withdrawn).is_pending());
    assert_eq!(
        text(&call(&personal_lane, "withdraw", "take-back").await.unwrap()),
        "withdrawn"
    );
    assert!(
        !pulled_back.is_finished(),
        "the provider still owes the call's result"
    );
    assert_eq!(
        timeout(Duration::from_secs(5), withdrawn).await.unwrap(),
        None
    );
    assert_eq!(
        text(
            &call(&personal_lane, "finish", "finish-withdrawn")
                .await
                .unwrap()
        ),
        "finished"
    );
    assert_eq!(text(&pulled_back.await.unwrap()), "nothing changed");

    let stopped = call(&personal_lane, "stopped", "question");
    timeout(Duration::from_secs(5), questions.wait("carrier", "stopped"))
        .await
        .unwrap();
    personal_lane.cancel("stopped", Stop::Other).await;
    assert!(matches!(
        timeout(Duration::from_secs(5), stopped)
            .await
            .unwrap()
            .unwrap(),
        Outcome::Cancelled
    ));
    assert!(questions.current("carrier", "stopped").is_none());

    let managed = SubcProvider::with_upgrade(rig.connection.clone(), Default::default());
    let managed_lane = lane(&rig, &managed).await;
    assert_eq!(
        text(&call(&managed_lane, "managed-read", "x").await.unwrap()),
        "SCOPED_OWNER_EXECUTED"
    );
    let evidence = std::fs::read_to_string(rig.dir.path().join("aft.log")).unwrap();
    let rows: Vec<Value> = evidence
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    // Only Pi draws a tool's display data (`harness-display/v1`), and this is OpenCode.
    let asks = |row: &&Value| {
        let caps = row["consumer_capabilities"].as_array();
        caps.is_some_and(|caps| caps.contains(&json!("asks_person/v1")))
    };
    let personal = rows.iter().find(asks);
    let personal = personal.unwrap_or_else(|| panic!("nobody can ask the person: {rows:?}"));
    assert_eq!(
        personal["consumer_capabilities"],
        json!([
            "asks_person/v1",
            "call-yield/v1",
            "elicitation",
            "held-reply/v1",
            "tool-result/v1"
        ])
    );
    let managed = rows.last().unwrap();
    assert_eq!(
        managed["consumer_capabilities"],
        json!(["call-yield/v1", "held-reply/v1", "tool-result/v1"])
    );
}
