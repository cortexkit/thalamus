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
        Lane, NoticeSender, NoticeTarget, Outcome, ProviderNotice, Selection, SessionBind,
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

fn call(lane: &Arc<Lane>, key: &'static str) -> tokio::task::JoinHandle<Outcome> {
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
        lane.execute(target, session, "read", key, json!({"filePath":"x"}))
            .await
    })
}

fn text(outcome: &Outcome) -> &str {
    match outcome {
        Outcome::Completed { result } => result["content"][0]["text"].as_str().unwrap(),
        other => panic!("the call didn't complete: {other:?}"),
    }
}

/// Run it with `cargo nextest`, which gives each test a process of its own: the test takes
/// on the scope owner's launch identity through environment variables, which other tests
/// must not see.
#[tokio::test]
#[ignore = "requires THALAMUS_SUBCONSCIOUS_ROOT at the pinned test daemon revision"]
async fn real_daemon_a_call_during_its_providers_restart_returns_the_result() {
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
            "env":{"FIXTURE_EVIDENCE":evidence,"FIXTURE_HOLD":hold}})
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
    let _daemon = Daemon {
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

    let selection: Selection =
        serde_json::from_value(json!({"module_id":"aft","allow":["read"]})).unwrap();
    let provider = SubcProvider::with_upgrade(connection_path.clone(), Default::default());
    let scope: SessionScope = serde_json::from_value(
        json!({"owner":"reserved:prefrontal-core","ref":"carrier","epoch":1}),
    )
    .unwrap();
    let ledger = ledger(&rig.join("ledger"));
    let deadline = Instant::now() + Duration::from_secs(60);
    let lane = loop {
        // `aft` may still be starting.
        match Lane::freeze(
            provider.clone(),
            ledger.clone(),
            scope.clone(),
            std::slice::from_ref(&selection),
            SessionBind {
                identity: BindIdentity::new("opencode2", "restart"),
            },
        )
        .await
        {
            Ok(lane) => break lane,
            Err(error) => assert!(Instant::now() < deadline, "no lane: {error:?}"),
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    // This call leaves its route in the lane, as a session's earlier calls do.
    assert_eq!(
        text(&call(&lane, "before").await.unwrap()),
        "SCOPED_OWNER_EXECUTED"
    );

    let connection = connection_file::read(&connection_path).unwrap();
    let endpoint = &connection.endpoints[0];
    let mut control = TcpStream::connect((endpoint.host.as_str(), endpoint.port))
        .await
        .unwrap();
    authenticate_client(&mut control, &connection, Duration::from_secs(2))
        .await
        .unwrap();
    // The new process waits before it registers, so the call certainly comes meanwhile.
    std::fs::write(&hold, b"").unwrap();
    let restart = tokio::spawn(async move {
        let request = json!({"op":"supervisor.restart","module_id":"aft"});
        rpc(&mut control, 0, 0, 1, request).await;
        control
    });
    wait_for_file(&hold.with_extension("held")).await;
    let during = call(&lane, "during");
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(!during.is_finished(), "{:?}", during.await);
    std::fs::remove_file(&hold).unwrap();
    let outcome = timeout(Duration::from_secs(60), during)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(text(&outcome), "SCOPED_OWNER_EXECUTED");
    let mut control = restart.await.unwrap();

    // Switched off, it doesn't come back by itself: the call fails at once.
    let disable = json!({"op":"supervisor.set_enabled","module_id":"aft","enabled":false});
    rpc(&mut control, 0, 0, 2, disable).await;
    let outcome = timeout(Duration::from_secs(10), call(&lane, "off"))
        .await
        .expect("a call of a switched-off provider waited")
        .unwrap();
    assert_eq!(
        json!(outcome),
        json!({"outcome":"provider_unavailable","provider":"aft",
            "message":"provider_unavailable: aft"})
    );
}
