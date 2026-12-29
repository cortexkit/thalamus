//! A chat moves from OpenCode 2 into a real Pi, which opens the session file the move wrote,
//! and goes on there.
use super::harness_move_border::{
    goes_on, photos, read_through, seal_under, source_chat, switch, Source,
};
use super::*;
use crate::config::HostedHeadsConfig;
use crate::management::OpenModel;
use crate::pi_head::{open::tests as open_tests, PiHeadHost};
use crate::pi_hosted;
use crate::runner::host::{Host, OPENCODE2, PI};
use crate::RunnerAssembly;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

/// The person's own Pi settings under `home`: a sign-in plugin that does nothing, since the
/// stand-in model needs none.
pub(super) fn person_settings(home: &Path) {
    let agent = home.join(".pi/agent");
    let name = "@cortexkit/pi-anthropic-auth";
    let package = agent.join(name);
    std::fs::create_dir_all(&package).unwrap();
    let write = |file: PathBuf, value: Value| std::fs::write(file, value.to_string()).unwrap();
    write(
        agent.join("settings.json"),
        json!({"packages": [format!("./{name}")]}),
    );
    write(
        package.join("package.json"),
        json!({"name": name, "type": "module", "pi": {"extensions": ["./index.js"]}}),
    );
    std::fs::write(
        package.join("index.js"),
        "export default function noAuth() {}\n",
    )
    .unwrap();
}

/// The pinned Pi, with the stand-in model on `port` as its only one.
pub(super) fn pi_config(root: &Path, port: u16, commit: &str) -> HostedHeadsConfig {
    let pi = std::env::var_os("PI_BIN").expect("set PI_BIN to the pinned Pi");
    let pi = std::fs::canonicalize(pi).unwrap();
    let node = std::process::Command::new("which")
        .arg("node")
        .output()
        .unwrap();
    let node = PathBuf::from(String::from_utf8(node.stdout).unwrap().trim());
    let agent = pi_hosted::sessions::prepare_agent(root, None).unwrap();
    let models = json!({"providers": {"probe": {
        "baseUrl": format!("http://127.0.0.1:{port}/v1"), "api": "openai-completions",
        "apiKey": "test",
        "models": [{"id": "probe", "name": "Probe", "contextWindow": 32768, "maxTokens": 1024,
            "input": ["text", "image"], "reasoning": false}]}}});
    std::fs::write(agent.join("models.json"), models.to_string()).unwrap();
    let extension = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../pi-extension/thalamus");
    std::os::unix::fs::symlink(
        std::fs::canonicalize(extension).unwrap(),
        root.join(format!("pi-extension-{commit}")),
    )
    .unwrap();
    HostedHeadsConfig {
        found: None,
        extension_choice: Default::default(),
        loader: None,
        pi,
        node: node.parent().unwrap().to_owned(),
        cache_policy: Vec::new(),
        plugins: None,
        env: [
            ("PI_OFFLINE", "1"),
            ("PI_SKIP_VERSION_CHECK", "1"),
            ("PI_TELEMETRY", "0"),
        ]
        .into_iter()
        .map(|(key, value)| (key.to_owned(), value.to_owned()))
        .collect(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2, Pi 1.12.0 in PI_BIN, Node, python3 and the holder image; loopback models"]
async fn real_harness_move_after_a_border_to_pi() {
    let Source {
        mut rig,
        mc,
        binding: source,
        plan,
        covered,
    } = source_chat("move-after-a-border-pi", false, false).await;
    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let (_model, port) = stand_in_model(&repo, false);
    let home = tempfile::tempdir().unwrap();
    person_settings(home.path());
    let commit = pi_hosted::build_commit().unwrap_or_else(|| "012345678".to_owned());
    let config = pi_config(&rig.root, port, &commit);

    let pi = Arc::new(PiHeadHost::new(rig.ledger.clone()).unwrap());
    let opencode = Arc::new(crate::opencode2::Opencode2Host::new(
        rig.ledger.clone(),
        rig.config.clone(),
        &rig.root,
    ));
    opencode.set_generation(rig.generation + 1);
    opencode.set_secrets(rig.secrets.clone());
    let runner = Runner::with_hosts(
        rig.store.clone(),
        crate::high_water::test_handle(&rig.store),
        rig.ledger.clone(),
        BTreeMap::from([
            (OPENCODE2.into(), opencode.clone() as Arc<dyn Host>),
            (PI.into(), pi.clone() as Arc<dyn Host>),
        ]),
        Some(Arc::new(ProviderHandle(rig.provider.clone()))),
    )
    .unwrap();
    super::super::test_providers::attach_with_moved_views(
        &runner,
        &rig.store,
        &mc,
        Some(rig.root.join("translated-moved-views")),
    );
    runner.set_harness_move_root(rig.root.clone());
    seal_under(&runner, &rig.root);
    rig.running = crate::opencode2::start(&runner, opencode.clone())
        .await
        .unwrap();
    opencode.start_server().await.unwrap();
    let endpoint = open_tests::endpoint_of(&runner, &pi);
    let hosted = pi_hosted::start_for_move_test(
        &endpoint,
        rig.generation + 1,
        &rig.root,
        home.path(),
        commit,
        config,
        rig.secrets.clone(),
    );
    runner.background_recovery().await;
    let _watcher = runner.spawn_watcher();

    // The move asks the module's own reading of Pi's catalog for the model's limits.
    let probe: OpenModel =
        serde_json::from_value(json!({"provider": "probe", "id": "probe"})).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(90), async {
        while pi.catalog_limits(&probe) != Ok(Some((32_768, 1_024))) {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("Pi's catalog was never read");

    let (_, mut native) = read_through(&runner, &source, covered).await;
    let moved = switch(&runner, &source, PI, &model(), &plan, covered).await;
    let closed = moved.list.sealed_through.ordinal;
    native.truncate(closed as usize);
    let session = runner
        .session(&moved.binding.session_ref().unwrap())
        .unwrap()
        .unwrap();
    let Some(crate::runner::store::harness_content::ContentLocator::Pi { file, .. }) =
        session.content
    else {
        panic!("the moved chat names no Pi session file");
    };
    // Pi goes on in the file the move wrote.
    let started = std::fs::read_to_string(&file).unwrap();
    assert!(started.contains(&moved.list.messages[0].entry.mid));

    goes_on(&runner, &moved, "PI", &|| {
        open_tests::captures(port)
            .into_iter()
            .map(|request| request["body"].clone())
            .collect()
    })
    .await;
    let written = std::fs::read_to_string(&file).unwrap();
    assert!(written.starts_with(&started) && written.contains("PI-TURN-2"));

    let (shape, old) = read_through(&runner, &moved.binding, closed).await;
    assert_eq!(shape.as_deref(), Some("broca"));
    let named = |rows: &[Value]| -> Vec<(Value, Value)> {
        rows.iter()
            .map(|row| (row["ordinal"].clone(), row["mid"].clone()))
            .collect()
    };
    assert_eq!(named(&old), named(&native), "the same messages");
    assert!(
        !photos(&runner, &moved.binding, &old).await.is_empty(),
        "the closed messages have a photo"
    );
    hosted.shutdown().await;
    rig.running.shutdown().await;
}
