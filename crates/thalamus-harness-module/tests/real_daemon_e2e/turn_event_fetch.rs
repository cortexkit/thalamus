use super::*;
use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
use std::{path::Path, time::SystemTime};
use thalamus_harness::{
    contract::{
        AdapterEvent, AdapterEventKind, FactSource, HarnessIdentity, Quality, SessionId, TurnId,
        TurnOutcome,
    },
    session_events::{from_adapter_event, Observation, SessionBinding},
};
use thalamus_harness_module::session_events::{Bodies, Notice};

const READER: &str = "astrocyte";
const UNLISTED: &str = "unlisted-test-module";

/// What the daemon's HELLO_ACK says about the store at `path`.
pub(super) fn store_ack(path: &Path) -> subc_protocol::ModuleHelloAckBody {
    scratch::create_private_dir_all(path.parent().unwrap()).unwrap();
    subc_protocol::ModuleHelloAckBody {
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
                    path: path.display().to_string(),
                },
            })
            .unwrap(),
        ),
    }
}

fn seed_turn_event(data: &Path) -> Notice {
    let path = data.join("cortexkit").join(MODULE_ID).join("store.db");
    let ack = store_ack(&path);
    let (store, ledger, _) = thalamus_harness_module::wire::open_ledger(&ack).unwrap();
    let now = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let binding =
        SessionBinding::new(MODULE_ID, HarnessIdentity::Pi, "producer-session", None).unwrap();
    let event = from_adapter_event(
        &binding,
        &AdapterEvent {
            session: SessionId("producer-session".into()),
            sequence: 2,
            quality: Quality::Strong,
            source: FactSource::Protocol,
            kind: AdapterEventKind::TurnEnded {
                turn_id: TurnId("turn-1".into()),
                outcome: TurnOutcome::Succeeded,
            },
        },
        &Observation {
            at_ms: now.try_into().unwrap(),
            ..Observation::default()
        },
    )
    .unwrap();
    let notice = Notice::new(&event, None, None);
    Bodies::open(store.clone())
        .unwrap()
        .save(&notice, now.try_into().unwrap())
        .unwrap();
    // The test starts no event bus: store the publish mark before the module opens the body.
    let published_at = i64::try_from(now).unwrap();
    store
        .with_conn_fenced(|db| {
            assert_eq!(
                db.execute(
                    "UPDATE harness_event_body SET published_at=?1 WHERE event_key=?2",
                    rusqlite::params![published_at, notice.event_key],
                )?,
                1
            );
            Ok(())
        })
        .unwrap();
    ledger
        .lock()
        .unwrap()
        .high_water()
        .unwrap()
        .close()
        .unwrap();
    notice
}

#[tokio::test]
#[ignore = "requires THALAMUS_SUBCONSCIOUS_ROOT at the pinned test daemon revision"]
async fn real_daemon_claim_bound_reader_fetches_stored_turn_event() {
    let dir = tempfile::Builder::new().prefix("th-r-").tempdir().unwrap();
    let rig = dir.path();
    let daemon = ckdev_binary(pinned_daemon::build_ck_subc());
    let harness = ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus-harness"));
    let fixture = ckdev_binary(env!("CARGO_BIN_EXE_harness-native-fixture"));
    let home = rig.join("config");
    let config = home.join("cortexkit");
    let runtime = rig.join("runtime");
    let data = rig.join("data");
    for path in [&config, &runtime, &data] {
        scratch::create_private_dir_all(path).unwrap();
    }
    let notice = seed_turn_event(&data);
    let harness_config = rig.join("harness.json");
    std::fs::write(&harness_config, br#"{"format":2}"#).unwrap();
    let reader = |id: &str| {
        json!({"program":fixture,"reserved":true,"registration_channel":true,"env":{
            "FIXTURE_TURN_EVENT_KEY":notice.event_key,"FIXTURE_EVIDENCE":rig.join(id),
        }})
    };
    std::fs::write(
        config.join("subc.jsonc"),
        json!({
            "version":1,"storage":{"backend":"sqlite","data_home":data},
            "modules":{
                MODULE_ID:{"program":harness,"reserved":true,"registration_channel":true,"args":[],
                    "env":{"THALAMUS_HARNESS_CONFIG":harness_config,"XDG_CONFIG_HOME":home}},
                "claustrum":{"program":fixture,"reserved":true,
                    "env":{"FIXTURE_EVIDENCE":rig.join("vault.json")}},
                READER:reader(READER),
                UNLISTED:reader(UNLISTED),
            }
        })
        .to_string(),
    )
    .unwrap();
    let mut command = Command::new(daemon);
    #[cfg(unix)]
    command.process_group(0);
    command
        .env("XDG_CONFIG_HOME", &home)
        .env("XDG_RUNTIME_DIR", &runtime)
        .env("XDG_DATA_HOME", &data)
        .env("SUBC_PORT", "0")
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit());
    #[cfg(windows)]
    command
        .env("USERPROFILE", rig)
        .env("APPDATA", &home)
        .env("LOCALAPPDATA", &data);
    set_test_child_umask(&mut command);
    let _daemon = Daemon {
        child: command.spawn().unwrap(),
    };

    let connection_path = runtime.join("subc-connection.json");
    wait_for_file(&connection_path).await;
    let connection = connection_file::read(&connection_path).unwrap();
    let endpoint = &connection.endpoints[0];
    let mut direct = TcpStream::connect((endpoint.host.as_str(), endpoint.port))
        .await
        .unwrap();
    authenticate_client(&mut direct, &connection, Duration::from_secs(2))
        .await
        .unwrap();
    let evidence = wait_json(&rig.join(READER), Value::is_object).await;
    let unlisted = wait_json(&rig.join(UNLISTED), Value::is_object).await;
    let routes = rpc(
        &mut direct,
        0,
        0,
        1,
        json!({"op":"supervisor.routes","module_id":MODULE_ID}),
    )
    .await;
    for module_id in [READER, UNLISTED] {
        assert!(
            routes["modules"][0]["routes"]
                .as_array()
                .unwrap()
                .iter()
                .any(|route| {
                    route["consumer"] == json!({"kind":"reserved","module_id":module_id})
                }),
            "the daemon did not attest the supervised reader {module_id}: {routes}"
        );
    }

    let mut corr = 2;
    let route = route_open(
        &mut direct,
        &mut corr,
        json!({"op":"route.open","target":RouteTarget::ManagementSurface { module_id: MODULE_ID.into() },
            "identity":BindIdentity::new(READER, "runs-reader")}),
        Instant::now() + Duration::from_secs(60),
    )
    .await
    .unwrap();
    let (kind, body) = rpc_frame(
        &mut direct,
        route["route_channel"].as_u64().unwrap().try_into().unwrap(),
        route["route_epoch"].as_u64().unwrap().try_into().unwrap(),
        corr + 1,
        json!({"method":"events_get","params":{"event_key":notice.event_key,"event_name":"turn_ended","version":1}}),
    )
    .await;
    assert_eq!(kind, FrameType::Error, "{}", String::from_utf8_lossy(&body));
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap()["code"],
        "event_not_visible"
    );
    assert_eq!(
        unlisted["right_name"]["code"], "event_not_visible",
        "{unlisted}"
    );
    let reply = &evidence["right_name"];
    assert_eq!(
        reply["result"]["body"], notice.body,
        "claim-bound reader: {reply}"
    );
    assert_eq!(reply["result"]["digest"], notice.digest, "{reply}");
    assert_eq!(
        evidence["wrong_name"]["code"], "event_name_mismatch",
        "{evidence}"
    );
}
