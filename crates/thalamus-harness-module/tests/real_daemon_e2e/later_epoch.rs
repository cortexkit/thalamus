//! A scope that its owner ends and registers again, against the real daemon: a session's tool
//! route opens under the later epoch, because the daemon says that this one is live.
use super::*;
use std::sync::Arc;
use subc_client_rs::{CallOptions, ConsumerOptions, SubcConsumer};
use subc_protocol::Principal;
use thalamus_harness_module::{
    management::SessionScope,
    native_tools::{Provider as _, SubcProvider},
    runner::daemon_upgrade::Upgrade,
    scope_epochs::{Describe, Described, NoAnswer},
};

/// The scope's owner, a module of its own. Only a registered module can register scopes or ask
/// about them, so it sends this test's control requests on its connection.
struct Owner(SubcConsumer);

impl Owner {
    async fn control(&self, request: Value) -> Value {
        let target = RouteTarget::ManagementSurface {
            module_id: "prefrontal-core".into(),
        };
        let bind = BindIdentity::new("test", "owner");
        let body = json!({"method": "fixture.control", "params": request}).to_string();
        let reply = self
            .0
            .call(target, bind, body.into_bytes(), CallOptions::default());
        serde_json::from_slice(&reply.await.unwrap()).unwrap()
    }

    async fn register(&self, generation: u64, epoch: u64) {
        let scopes = json!([{"ref": "carrier", "scope_epoch": epoch, "kind": "head"}]);
        let sync = json!({"op": "scope.sync", "generation": generation, "scopes": scopes});
        let reply = self.control(sync).await;
        assert_eq!(reply["results"][0]["outcome"], "replaced", "{reply}");
    }
}

#[async_trait::async_trait]
impl Describe for Owner {
    async fn describe(&self, owner: &Principal, scope_ref: &str) -> Result<Described, NoAnswer> {
        let request = json!({"op": "scope.describe", "owner": owner, "ref": scope_ref});
        let reply = self.control(request).await;
        let owner_synced = reply["owner_synced"].as_bool().ok_or(NoAnswer::Failed)?;
        let owner_configured = reply["owner_configured"]
            .as_bool()
            .ok_or(NoAnswer::Failed)?;
        Ok(Described {
            live: serde_json::from_value(reply["scope"].clone()).map_err(|_| NoAnswer::Failed)?,
            owner_synced,
            owner_configured,
            gone: reply["status"] == "not_live" && (owner_synced || !owner_configured),
        })
    }
}

/// Run it with `cargo nextest`, which gives each test a process of its own: the test takes on
/// the scope owner's launch identity through environment variables.
#[tokio::test]
#[ignore = "requires THALAMUS_SUBCONSCIOUS_ROOT at the pinned test daemon revision"]
async fn real_daemon_a_refused_route_opens_under_its_scopes_later_epoch() {
    let dir = tempfile::Builder::new().prefix("th-e-").tempdir().unwrap();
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
    let evidence = rig.join("owner.json");
    let module = |evidence: &std::path::Path| {
        json!({"program": fixture, "reserved": true, "drain_timeout_ms": 500,
            "env": {"FIXTURE_EVIDENCE": evidence, "FIXTURE_CONTROL": "1"}})
    };
    let modules =
        json!({"aft": module(&rig.join("aft.log")), "prefrontal-core": module(&evidence)});
    let storage = json!({"backend": "sqlite", "data_home": data});
    let settings = json!({"version": 1, "storage": storage, "modules": modules});
    std::fs::write(config.join("subc.jsonc"), settings.to_string()).unwrap();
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
    let connection = runtime.join("subc-connection.json");
    wait_for_file(&connection).await;
    let owner = wait_json(&evidence, |body| body["consumer_identity"].is_object()).await;
    // Set after the daemon started, so that no child of this test inherits it.
    let identity = &owner["consumer_identity"];
    std::env::set_var("SUBC_MODULE_ID", identity["module_id"].as_str().unwrap());
    let nonce = identity["launch_nonce"].as_str().unwrap();
    std::env::set_var("SUBC_LAUNCH_NONCE", nonce);

    let consumer = SubcConsumer::connect(&connection, ConsumerOptions::default());
    let owner = Arc::new(Owner(consumer.await.unwrap()));
    let upgrade = Arc::new(Upgrade::default());
    let scope: SessionScope = serde_json::from_value(
        json!({"owner": "reserved:prefrontal-core", "ref": "carrier", "epoch": 1}),
    )
    .unwrap();
    let followed = upgrade.scopes.follow_for_test(owner.clone());
    let provider = SubcProvider::with_upgrade(connection.clone(), upgrade.clone());
    let bind = BindIdentity::new("opencode2", "later-epoch");
    let open = || provider.open_detailed("aft", Some(&bind), Some(&scope));

    let deadline = Instant::now() + Duration::from_secs(60);
    // `aft` may still be starting.
    while let Err(error) = open().await {
        assert!(Instant::now() < deadline, "no route: {:?}", error.outcome);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(followed.epochs().is_empty(), "epoch 1 was live");

    owner.register(2, 2).await;
    let opened = open().await;
    let opened = opened.map_err(|error| error.outcome).unwrap();
    assert_eq!(followed.epochs(), [2]);
    let read = json!({"name": "read", "arguments": {"filePath": "x"}});
    let answer = opened.route.request(read, Duration::from_secs(10)).await;
    assert_eq!(
        answer.unwrap()["content"][0]["text"],
        "SCOPED_OWNER_EXECUTED"
    );

    // Its owner ends the scope and registers no other.
    let sync = json!({"op": "scope.sync", "generation": 3, "scopes": []});
    owner.control(sync).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let refused = open().await.err().expect("no epoch is live");
    let code = refused.refusal.and_then(|refusal| refusal.code);
    assert!(
        matches!(code.as_deref(), Some("scope_ended" | "scope_not_live")),
        "{code:?}"
    );
    let described = owner.describe(&scope.owner, "carrier").await.unwrap();
    assert_eq!((described.live, described.owner_synced), (None, true));
}
