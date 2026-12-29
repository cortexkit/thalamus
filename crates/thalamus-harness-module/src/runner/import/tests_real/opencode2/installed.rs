use super::*;
use crate::{
    config::{Deployment, LaunchConfig},
    harness_ops::StatusReader,
    harness_programs::Programs,
    runner::tests_opencode2_real::installed::install,
};

const TEST: &str = "runner::import::tests_real::opencode2::installed::real_opencode2_import_goes_on_once_opencode_is_installed";

async fn refused(runner: &Runner, method: &str, params: Value) {
    let bytes = serde_json::to_vec(&json!({"method":method,"params":params})).unwrap();
    let refusal = app::serve(runner, app::decode(&bytes).unwrap(), false)
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "harness_not_installed", "{refusal:?}");
    assert_eq!(
        refusal.detail,
        Some(json!({"subject":{"harness":"opencode2"}}))
    );
}

/// A chat of the person's own OpenCode comes over to a computer without a deployment file:
/// refused while OpenCode isn't installed, and brought over by the same request afterwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.6.7 in THALAMUS_OPENCODE2_BIN, THALAMUS_TEST_HOLDER_IMAGE, python3 and the four sign-in packages in THALAMUS_TEST_OPENCODE_AUTH_PACKAGES"]
async fn real_opencode2_import_goes_on_once_opencode_is_installed() {
    let Some(source) = isolated(TEST, "XDG_DATA_HOME") else {
        return;
    };
    let binary = fs::canonicalize(std::env::var_os("THALAMUS_OPENCODE2_BIN").unwrap()).unwrap();
    let rig = Rig::new(binary.clone());
    let root = rig.root.path().canonicalize().unwrap();
    let folder = root.join("project");
    fs::create_dir(&folder).unwrap();
    let native = "ses_from_the_person";
    let source_server =
        SourceServer::start(&binary, &source, &folder, false, &rig.config.providers).await;
    source_server.seed(&folder, native, vec![]);
    let (asked, messages) = source_server.write_turn(native).await;
    let reply = messages
        .iter()
        .find(|row| row["type"] == "assistant")
        .unwrap()["id"]
        .as_str()
        .unwrap();
    drop(source_server);

    // The sign-in plugins' stand-in transport asks for these; nothing uses them here.
    let env = json!({"opencode2":{"env":{
        "PI_TEST_UPSTREAM":format!("http://127.0.0.1:{}", rig.model.port),
        "PI_TEST_FETCH_LOG":root.join("fetch.log"),
    }}});
    let settings = crate::settings::parse(&env.to_string()).unwrap();
    let config = Arc::new(
        LaunchConfig::resolve(Path::new(""), Deployment::default(), settings)
            .beside(&root.join("config/thalamus-harness.jsonc")),
    );
    let programs = Programs::new(Arc::new(StatusReader::stored(root.clone())));
    // The one thing added to what an installed OpenCode gets: the loopback model.
    let mut launch = config.found_opencode2(&root).unwrap();
    launch.providers["model"] = json!("probe/probe");
    launch.providers["provider"]["probe"] = rig.config.providers["provider"]["probe"].clone();
    launch.providers["enabled_providers"]
        .as_array_mut()
        .unwrap()
        .push(json!("probe"));
    let (store, ledger) = crate::tests::open(&root.join("store.db"));
    let host = Arc::new(Opencode2Host::installed(
        ledger.clone(),
        launch,
        programs.clone(),
        &root,
    ));
    host.set_generation(store.epoch().max(1));
    let secrets = crate::module_secrets::Secrets::stand_in();
    let vault = crate::vault_relay::stand_in::StandIn::new();
    let relay = crate::vault_relay::Relay::start(&root, vault).unwrap();
    secrets.set_relay(relay.hosted());
    host.set_secrets(secrets);
    host.set_compat(crate::wire::start_compat(&root, config));
    host.set_vault_relay(crate::vault_relay::HostVault::Relay(relay.hosted()));
    let provider = FakeProvider::with_modules(&["prefrontal-core", "magic-context"]);
    let runner = Runner::with_hosts(
        store.clone(),
        crate::high_water::test_handle(&store),
        ledger,
        BTreeMap::from([("opencode2".into(), host.clone() as Arc<dyn Host>)]),
        Some(Arc::new(ProviderHandle(provider))),
    )
    .unwrap();
    runner.set_harness_move_root(root.clone());
    test_providers::attach_to_runner(&runner, &store, &rig.mc);
    let running = crate::opencode2::start(&runner, host.clone())
        .await
        .unwrap();

    let request = json!({"request_key":format!("{native}-prepare"),
        "import_id":"real-host-import", "tag_floor":FLOOR,
        "source":{"harness":"opencode2","session":native}});
    refused(&runner, app::PREPARE, request).await;
    assert!(!root.join("imports").exists());

    install(&programs, 1);
    tokio::time::timeout(Duration::from_secs(120), async {
        while host.running_client().await.is_none() {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("the install started no server");
    let rows = [
        Row {
            mid: &asked,
            numbered: &[(0, "THINK_USAGE")],
        },
        Row {
            mid: reply,
            numbered: &[(1, "Thought it through.")],
        },
    ];
    let chat = Chat::install(&runner, &folder, "opencode2", native, &rows, 2).await;
    chat.start(&runner, &rig.mc, 0, None).await;
    let sent = chat.turn(&runner, &rig.model, "FIRST_AFTER_IMPORT").await;
    chat.assert_first_request(&sent, 0, None, "FIRST_AFTER_IMPORT");
    running.shutdown().await;
}
