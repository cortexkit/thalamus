use super::*;
use crate::{
    config::{Deployment, LaunchConfig},
    harness_install::{
        by_hand::{self, stand_in},
        InstallStore,
    },
    harness_ops::StatusReader,
    holder_launch::{compat::Verdict, digest},
    management::SharedLedger,
    opencode2::{launch_facts, Opencode2Host},
    runner::{host::Host, Runner},
    RunnerAssembly,
};
use std::fs;
use thalamus_holder::record::{self, HolderRecord};

struct Rig {
    _dir: tempfile::TempDir,
    root: PathBuf,
    programs: Arc<Programs>,
    config: Arc<LaunchConfig>,
    host: Arc<Opencode2Host>,
    runner: Arc<Runner>,
    ledger: SharedLedger,
}

fn found(root: &Path) -> LaunchConfig {
    LaunchConfig::resolve(Deployment::default(), Default::default())
        .beside(&root.join("config/thalamus-harness.jsonc"))
}

impl Rig {
    /// A module's OpenCode host on a computer without a deployment file, which records what
    /// it would start instead of starting it.
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let (db, ledger) = crate::tests::open(&root.join("store.db"));
        let programs = Programs::new(Arc::new(StatusReader::stored(root.clone())));
        let config = Arc::new(found(&root));
        let host = Arc::new(Opencode2Host::installed(
            ledger.clone(),
            config.found_opencode2(&root).unwrap(),
            programs.clone(),
            &root,
        ));
        host.set_vault_relay(crate::vault_relay::HostVault::Unavailable);
        host.set_compat(crate::wire::start_compat(&root, config.clone()));
        host.seams
            .launch_spec
            .set(std::sync::Mutex::new(None))
            .unwrap();
        let runner = Runner::with_hosts(
            db.clone(),
            crate::high_water::test_handle(&db),
            ledger.clone(),
            BTreeMap::from([(HARNESS.to_owned(), host.clone() as Arc<dyn Host>)]),
            None,
        )
        .unwrap();
        Self {
            _dir: dir,
            root,
            programs,
            config,
            host,
            runner,
            ledger,
        }
    }

    /// The launch a start asks a holder for.
    async fn started(&self) -> thalamus_holder::LaunchSpec {
        let refusal = self.host.start_server().await.unwrap_err();
        assert_eq!(refusal["error"], "test_launch_captured", "{refusal}");
        let spec = self.host.seams.launch_spec.get().unwrap();
        let spec = spec.lock().unwrap().take();
        spec.unwrap()
    }

    fn settings(&self) -> Value {
        serde_json::from_slice(&fs::read(self.root.join("opencode2-server/opencode.json")).unwrap())
            .unwrap()
    }

    /// The record of a running server that was started as `spec`: this test's process.
    fn running(&self, spec: &thalamus_holder::LaunchSpec) -> HolderRecord {
        let (_, mut held) = digest::tests::live_opencode2_holder(
            &self.root,
            &spec.launch_digest,
            &spec.plugin.digest,
        );
        held.relay_provisioned = true;
        held
    }
}

fn harness_refusal(refusal: &Value, code: &str) {
    assert_eq!(refusal["error"], code, "{refusal}");
    assert_eq!(
        refusal["detail"]["subject"]["harness"], "opencode2",
        "{refusal}"
    );
}

#[tokio::test]
async fn each_start_takes_the_version_installed_then_and_a_missing_one_is_named() {
    let rig = Rig::new();
    harness_refusal(
        &rig.host.start_server().await.unwrap_err(),
        "harness_not_installed",
    );
    assert!(!rig.host.wanted.load(std::sync::atomic::Ordering::SeqCst));
    assert!(!rig.root.join("opencode2-server").exists());

    let first = stand_in(rig.programs.store(), "2.6.7+1", "2.6.7", "first");
    let spec = rig.started().await;
    assert_eq!(spec.program, first.executable);
    let settings = rig.settings();
    let loaded: Vec<&str> = settings["plugin"]
        .as_array()
        .unwrap()
        .iter()
        .map(|plugin| plugin.as_str().unwrap())
        .collect();
    // The accessor, the four sign-in plugins in their order, and the loader last.
    let tail = [
        "vault-accessor",
        "opencode-anthropic-auth",
        "opencode-openai-auth",
        "opencode-claustrum-auth",
        "opencode-antigravity-auth",
        "loader",
    ];
    assert_eq!(loaded.len(), tail.len(), "{loaded:?}");
    for (path, tail) in loaded.iter().zip(tail) {
        assert!(path.trim_end_matches('/').ends_with(tail), "{path} {tail}");
    }
    for plugin in &loaded[1..5] {
        assert!(plugin.contains("2.6.7%2B1") || plugin.contains("2.6.7+1"));
    }
    #[cfg(unix)]
    for folder in ["", "antigravity-auth", "claustrum-auth"] {
        use std::os::unix::fs::PermissionsExt;
        let folder = rig.root.join("provider-auth").join(folder);
        let mode = fs::metadata(&folder).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o700, "{}", folder.display());
    }

    // The same program with newer sign-in plugins is another version.
    let second = stand_in(rig.programs.store(), "2.6.7+2", "2.6.7", "second");
    assert_eq!(rig.started().await.program, second.executable);
    assert_ne!(first.executable, second.executable);
}

#[tokio::test]
async fn a_version_this_build_was_not_checked_with_is_named_broken_and_never_started() {
    let rig = Rig::new();
    stand_in(rig.programs.store(), "2.99.0+1", "2.99.0", "x");
    let refusal = rig.host.start_server().await.unwrap_err();
    harness_refusal(&refusal, "harness_broken");
    assert!(
        refusal["message"]
            .as_str()
            .unwrap()
            .contains("newer CortexKit"),
        "{refusal}"
    );
    let source = rig.host.installed.as_ref().unwrap();
    assert!(matches!(
        source.available().await,
        Err(NoProgram::Broken(_))
    ));
    assert!(!rig.root.join("opencode2-server").exists());
}

#[test]
fn a_set_with_a_missing_or_misplaced_sign_in_plugin_is_refused() {
    let folder = |plugin: &str| SignInPlugin {
        plugin: plugin.into(),
        folder: PathBuf::from("/v").join(by_hand::plugin_folder(plugin)),
    };
    let all: Vec<_> = by_hand::SIGN_INS.map(folder).to_vec();
    assert_eq!(load_order(&all).unwrap().len(), 4);
    assert!(load_order(&all[1..])
        .unwrap_err()
        .contains("anthropic-auth"));
    // The relay would give this plugin the logins of another one.
    let mut crossed = all.clone();
    crossed[0].folder = all[1].folder.clone();
    assert!(load_order(&crossed)
        .unwrap_err()
        .contains("doesn't name it"));
}

/// The deployment file of a computer set up by hand, in today's form, with its programs and
/// folders where the installed ones lie.
fn by_deployment_file(root: &Path, installed: &Installed) -> LaunchConfig {
    let tree = RuntimeTree::OpenCode2.folder(root);
    let state = |name: &str| root.join("provider-auth").join(name);
    let folder = |plugin: &str| {
        &installed
            .sign_ins
            .iter()
            .find(|sign_in| sign_in.plugin == plugin)
            .unwrap()
            .folder
    };
    let claustrum = |provider: &str| json!({"provider": provider, "method": "claustrum-auth", "plugin": "claustrum-auth"});
    let file = json!({
        "format": 2,
        "model_facts": {"enabled": true},
        "opencode2": {
            "executable": installed.executable,
            "plugin": tree,
            "loader": tree.join("loader"),
            "providers": {"provider": {
                "google": {"options": {"headerTimeout": 660000}},
                "openai": {"options": {"chunkTimeout": 300000}},
            }},
            "hosts": {
                "cache_policy": ["openai", "anthropic"],
                "plugins": [folder("anthropic-auth"), folder("openai-auth"),
                    folder("claustrum-auth"), folder("antigravity-auth")],
                "env": {
                    "OPENCODE_ANTIGRAVITY_AUTH_VAULT_DIR": state("antigravity-auth"),
                    "OPENCODE_CLAUSTRUM_AUTH_STATE_DIR": state("claustrum-auth"),
                    "OPENCODE_OPENAI_AUTH_FILE": state("openai-auth.json"),
                    "OPENCODE_OPENAI_AUTH_STATE_FILE": state("openai-auth-state.json"),
                    "OPENCODE_MODELS_PATH": root.join("models.json"),
                },
                "logins": [
                    {"provider": "anthropic", "method": "native-claude-vault", "plugin": "anthropic-auth"},
                    {"provider": "openai", "method": "openai-auth-vault", "plugin": "openai-auth"},
                    {"provider": "google", "method": "antigravity-vault", "plugin": "antigravity-auth"},
                    claustrum("deepseek"), claustrum("cerebras"), claustrum("openrouter"),
                    claustrum("meta"), claustrum("opencode-go"), claustrum("ollama-cloud"),
                    claustrum("google-platform"), claustrum("openai-platform"),
                    claustrum("anthropic-platform"),
                ],
            },
        },
    });
    let deployment = Deployment::parse(file.to_string().as_bytes()).unwrap();
    LaunchConfig::resolve(deployment, Default::default())
}

/// Each name and value of the installed way, against a deployment file written out here.
/// Three things differ on purpose: a deployment file pins a model list, which the module's
/// model facts replace; it doesn't name the person's settings of the Claude plugin; and it
/// offers only providers with a login, not OpenCode's own, whose free models need none.
#[test]
fn an_installed_opencode_is_started_as_a_deployment_file_would_start_it() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let store = InstallStore::new(root.clone());
    let installed = stand_in(&store, "2.6.7+1", "2.6.7", "plugin");
    RuntimeTree::OpenCode2.prepare(&root).unwrap();

    let file = by_deployment_file(&root, &installed);
    let here = found(&root).with_installed(&root);
    assert!(file.model_facts_enabled && here.model_facts_enabled);
    let (mut file, mut here) = (file.opencode2.unwrap(), here.opencode2.unwrap());
    let env = |config: &mut Config, name: &str| config.hosts.env.remove(name);
    assert!(env(&mut file, "OPENCODE_MODELS_PATH").is_some());
    assert_eq!(
        env(&mut here, "ANTHROPIC_AUTH_SETTINGS_FILE").map(PathBuf::from),
        Some(root.join("config/anthropic-auth.jsonc"))
    );
    assert!(env(&mut here, "OPENCODE_MODELS_PATH").is_none());
    let offered = here.providers["enabled_providers"].as_array_mut().unwrap();
    assert_eq!(offered.pop(), Some(json!("opencode")));
    let facts = |config: &Config| launch_facts(config, true).unwrap();
    assert_eq!(facts(&here), facts(&file));
    // The rest of the configuration, which the launch facts don't cover.
    assert!(here == file, "the two ways configure the host differently");
}

/// A program or a set of plugins that was installed since a server started replaces that
/// server, and is never put into it: it holds only the version it was started from.
#[tokio::test]
async fn a_running_server_is_kept_until_another_version_is_installed() {
    let rig = Rig::new();
    stand_in(rig.programs.store(), "2.6.7+1", "2.6.7", "first");
    let compat = crate::wire::start_compat(&rig.root, rig.config.clone());
    let spec = rig.started().await;
    let held = rig.running(&spec);
    assert_eq!(compat.verdict(&held), Verdict::Adopt);
    // A later start of the module, or another build that stages itself, judges it the same.
    let restarted = crate::wire::start_compat(&rig.root, rig.config.clone());
    assert_eq!(restarted.verdict(&held), Verdict::Adopt);
    let digests = digest::expected(&rig.root, rig.config.clone());
    assert_eq!(digests["opencode2"].launch, spec.launch_digest);
    assert_eq!(digests["opencode2"].plugin, spec.plugin.digest);

    // Only the sign-in plugins change.
    stand_in(rig.programs.store(), "2.6.7+2", "2.6.7", "second");
    compat.installed_changed();
    assert!(
        matches!(compat.verdict(&held), Verdict::Drain(_)),
        "{:?}",
        compat.verdict(&held)
    );
}

/// The plugin's digest comes from this build, not from the disk: before the module of an
/// update has started, its files aren't there, and the running server must not be judged
/// unmeasurable.
#[test]
fn the_plugin_digest_is_the_one_its_written_folder_has() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let store = InstallStore::new(root.clone());
    stand_in(&store, "2.6.7+1", "2.6.7", "plugin");
    let digests = || digest::expected(&root, Arc::new(found(&root)))["opencode2"].clone();
    let before = digests();
    let tree = RuntimeTree::OpenCode2.prepare(&root).unwrap();
    assert_eq!(before, digests());
    assert_eq!(
        before.plugin,
        digest::content_digest(&tree.join(LOADER)).unwrap()
    );
}

#[tokio::test]
async fn a_running_server_keeps_its_version_through_a_module_restart() {
    let rig = Rig::new();
    let store = rig.programs.store();
    stand_in(store, "2.6.7+1", "2.6.7", "first");
    let spec = rig.started().await;
    let pin = || {
        let copy = store
            .selected(OPENCODE, crate::harness_discovery::SelectionMode::Launch)
            .unwrap();
        Arc::new(copy.unwrap().guard.unwrap())
    };
    let running = &rig.programs.opencode;
    running.hold(&rig.root, "opencode2", pin()).unwrap();
    assert_eq!(running.version("opencode2").as_deref(), Some("2.6.7+1"));
    rig.running(&spec);
    // The file beside the holder's record names one version, so no second server starts before
    // the first one's end.
    assert!(running.hold(&rig.root, "opencode2", pin()).is_err());
    running.release_gone(&rig.root, "opencode2");
    assert!(store.remove(OPENCODE).is_err(), "the server still runs");

    let restarted = || Programs::new(Arc::new(StatusReader::stored(rig.root.clone())));
    let next = restarted();
    assert!(next.hold_carried());
    stand_in(next.store(), "2.6.7+2", "2.6.7", "second");
    stand_in(next.store(), "2.6.7+3", "2.6.7", "third");
    next.store().recover_at_start(true);
    assert!(
        rig.root.join("harnesses/opencode/2.6.7+1").exists(),
        "a clean-up deleted the files of the running server"
    );
    // A running server whose version can't be told: nothing may be cleaned up.
    let note = record::record_path(&thalamus_holder::holders_dir(&rig.root), "opencode2")
        .with_extension("installed-version");
    fs::write(&note, "{").unwrap();
    let blind = restarted();
    let opencode = blind.hold_carried();
    assert!(!opencode);
    blind.store().recover_at_start(opencode);
    assert!(rig.root.join("harnesses/opencode/2.6.7+1").exists());

    // The server ends, and its version may go.
    let path = record::record_path(&thalamus_holder::holders_dir(&rig.root), "opencode2");
    let mut held = record::read_record(&path).unwrap().unwrap();
    held.holder.identity.start = "another boot".into();
    held.stopped = true;
    record::write_record(&path, &held).unwrap();
    next.opencode.release_gone(&rig.root, "opencode2");
    next.store().recover(OPENCODE).unwrap();
    assert!(!rig.root.join("harnesses/opencode/2.6.7+1").exists());
    assert!(restarted().hold_carried(), "nothing runs any more");
}

/// What a removal must not cut off. A turn and a waiting message are proven with a real
/// server.
#[tokio::test]
async fn a_removal_waits_for_reads_and_side_questions() {
    let rig = Rig::new();
    stand_in(rig.programs.store(), "2.6.7+1", "2.6.7", "first");
    let host = &rig.host;
    assert!(host.in_use(), "a host that is still starting isn't idle");
    host.runner.set(Arc::downgrade(&rig.runner)).ok().unwrap();
    assert!(!host.in_use());
    let read = crate::opencode2::call_on(&host.server_key());
    assert!(host.in_use());
    assert!(host.clone().let_go().await.is_err());
    drop(read);
    let question = host.forks.claim("fork").unwrap();
    assert!(host.clone().let_go().await.is_err());
    drop(question);

    // Refused, it changed nothing: a server can start.
    rig.started().await;
    let let_go = host.clone().let_go().await.ok().unwrap();
    let refusal = host.start_server().await.unwrap_err();
    assert_eq!(refusal["error"], "host_unavailable", "{refusal}");
    assert!(
        host.clone().let_go().await.is_err(),
        "one removal at a time"
    );
    drop(let_go);
    rig.started().await;
    let _ = &rig.ledger;
}

/// The person's own list counts alone, as it does beside a deployment file.
#[test]
fn a_list_of_providers_in_the_settings_replaces_the_whole_offer() {
    let settings =
        crate::settings::parse(r#"{"opencode2":{"enabled_providers":["openai","opencode"]}}"#)
            .unwrap();
    let config = LaunchConfig::resolve(Deployment::default(), settings);
    assert!(config.warnings.is_empty(), "{:?}", config.warnings);
    let found = config.found_opencode2(Path::new("/data")).unwrap();
    assert_eq!(
        found.providers["enabled_providers"],
        json!(["openai", "opencode"])
    );
}
