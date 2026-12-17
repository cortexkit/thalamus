use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

use cortexkit_role_llm_runner::serves::ServesEntry;
use serde_json::Value;
use thalamus_holder::{
    attached::Attached,
    process::StderrLog,
    record::{self, PluginEntry},
    LaunchSpec,
};
use tokio::sync::{mpsc, watch};

use super::{
    folder, head_facts, held_rpc, host, host_id, hosted_launch, launch_token, pi_launch_for,
    program_facts, read_records, spawn_holder_at, stop_held, Halt, HostedHeadsConfig,
    LaunchPurpose, PiRpc, Settings,
};
use crate::{
    holder_launch::digest,
    model_facts::Paths,
    module_secrets::Secrets,
    pi_head::HARNESS,
    private_fs,
    runner::serves::{all_models, bounded_list, explicit_models, State},
};

const CHECK_INPUTS: Duration = Duration::from_secs(30);
// Listed head IDs use `pi-<name>` and can have their own launch expectations.
const PROBE_ID: &str = "pi.catalog";

pub(super) async fn watch(
    settings: Arc<Settings>,
    state: Arc<State>,
    mut stop: watch::Receiver<Halt>,
) {
    let mut previous = None;
    let mut previous_head = None;
    let mut warned = false;
    while *stop.borrow_and_update() == Halt::Run {
        let (hosted, paths) = hosted_launch(&settings);
        let scan = tokio::task::spawn_blocking({
            let settings = settings.clone();
            let hosted = hosted.clone();
            move || {
                let program = program_facts(&hosted, &settings.home);
                let head = program
                    .as_ref()
                    .ok()
                    .and_then(|program| attached_head(&settings, &hosted, program));
                (program, head)
            }
        })
        .await;
        let (program, head) = scan.unwrap_or_else(|error| (Err(error.to_string()), None));
        let inputs = (program, paths.clone());
        let head_hash = head.as_ref().map(|(hash, _)| hash.clone());
        // A new attached head can replace a probe result. Losing a head does not by itself
        // invalidate the last inventory or justify starting another Pi with those inputs.
        if previous.as_ref() != Some(&inputs) || (head_hash.is_some() && previous_head != head_hash)
        {
            if *stop.borrow() != Halt::Run {
                return;
            }
            let result = match (&inputs.0, head) {
                (Err(error), _) => Err(error.clone()),
                (_, Some((_, rpc))) => inventory(&rpc).await,
                (_, None) => one_shot(&settings, &hosted, paths.clone()).await,
            };
            // The model paths can change during the RPC. Don't publish the result for
            // an obsolete launch; go straight back for the new inputs.
            if settings.compat.model_paths() != paths {
                continue;
            }
            if *stop.borrow() == Halt::Run {
                publish(&state, result, &mut warned);
            }
            previous = Some(inputs);
        }
        previous_head = head_hash;
        tokio::select! {
            _ = tokio::time::sleep(CHECK_INPUTS) => {}
            _ = stop.changed() => break,
        }
    }
}

fn attached_head(
    settings: &Settings,
    hosted: &HostedHeadsConfig,
    program: &Value,
) -> Option<(String, Arc<PiRpc>)> {
    let holders = thalamus_holder::holders_dir(&settings.data);
    read_records(&folder(&settings.data))
        .0
        .into_values()
        .find_map(|head| {
            let found = record::read_record(&record::record_path(&holders, &host_id(&head.name)))
                .ok()??;
            let entry = found.pi?;
            if entry.session_file != head.session_file
                || found.stopped
                || found.digest_algorithm.as_deref() != Some(digest::ALGORITHM)
            {
                return None;
            }
            let rpc = settings.host.attached_pi_rpc(&entry.launch_token_hash)?;
            let facts = head_facts(
                program.clone(),
                &head,
                hosted,
                &settings.home,
                settings.vault_relay.is_some(),
            );
            (found.launch_digest == digest::launch_digest(&facts))
                .then_some((entry.launch_token_hash, rpc))
        })
}

async fn inventory(rpc: &PiRpc) -> Result<Vec<Value>, String> {
    rpc.available_models()
        .await
        .map_err(|error| error.to_string())
}

fn prepare_probe_root(data: &std::path::Path) -> Result<std::path::PathBuf, String> {
    let root = data.join(PROBE_ID);
    let io = |error: std::io::Error| error.to_string();
    if let Err(error) = private_fs::create_dir(&root) {
        if error.kind() != std::io::ErrorKind::AlreadyExists {
            return Err(io(error));
        }
        if !private_fs::directory(&std::fs::symlink_metadata(&root).map_err(io)?) {
            return Err("the Pi catalog folder is not a private directory".into());
        }
        let path = record::record_path(&thalamus_holder::holders_dir(&root), PROBE_ID);
        if record::read_record(&path)
            .map_err(io)?
            .as_ref()
            .is_some_and(|found| record::absence(found) != record::Absence::Gone)
        {
            return Err("the previous Pi catalog holder is not proven gone".into());
        }
        std::fs::remove_dir_all(&root).map_err(io)?;
        private_fs::create_dir(&root).map_err(io)?;
    }
    root.canonicalize().map_err(io)
}

async fn one_shot(
    settings: &Settings,
    hosted: &HostedHeadsConfig,
    paths: Option<Paths>,
) -> Result<Vec<Value>, String> {
    let io = |error: std::io::Error| error.to_string();
    let root = prepare_probe_root(&settings.data)?;
    let journal = root.join("journal");
    std::fs::create_dir(&journal).map_err(io)?;
    let agent = super::super::sessions::prepare_agent(&settings.data, settings.health.as_deref())
        .map_err(|error| {
        error["message"]
            .as_str()
            .unwrap_or("invalid Pi agent folder")
            .to_owned()
    })?;
    let token = launch_token();
    let launch = pi_launch_for(
        &journal.join("session.jsonl"),
        settings,
        hosted,
        &token,
        LaunchPurpose::Catalog,
    )?;
    let held = host::prepare_held_session(launch, root.clone(), agent, root.join("launch"))
        .await
        .map_err(|error| error.to_string())?;
    let spec = LaunchSpec {
        host_id: PROBE_ID.into(),
        kind: HARNESS.into(),
        program: held.executable,
        args: held.arguments,
        env: held.env.into_iter().collect(),
        env_clear: true,
        cwd: Some(held.working_dir),
        launch_digest: String::new(),
        digest_algorithm: None,
        plugin: PluginEntry::default(),
        pi: None,
        // The catalog entry installs vault access without any session hooks.
        plugin_link: None,
        control: None,
        inventory: None,
        rpc: true,
        term_grace: None,
        stderr: Some(StderrLog {
            path: held.stderr_log,
            limit: held.stderr_limit,
        }),
    };
    // Nothing from a catalog-only launch needs a stored secret or a runner session.
    let secrets = Secrets::in_memory();
    let found = spawn_holder_at(settings, &root, &secrets, hosted, &spec, paths).await?;
    let (sender, events) = mpsc::unbounded_channel();
    let attached = Attached::attach(
        &secrets,
        &found,
        settings.generation,
        settings.hello_wait,
        sender,
        None,
        settings.compat.as_ref(),
    )
    .await;
    let result = match attached {
        Ok(attached) => {
            let attached = Arc::new(attached);
            let (broken, _) = watch::channel(None);
            let rpc = held_rpc(PROBE_ID, attached.clone(), events, Arc::new(broken));
            let models = inventory(&rpc).await;
            if stop_held(&attached, "catalog_listed", &secrets).await {
                std::fs::remove_dir_all(&root).map_err(io)?;
                models
            } else {
                Err("the Pi catalog holder is not proven stopped".into())
            }
        }
        Err(error) => Err(error),
    };
    secrets.revoke_relay(PROBE_ID);
    result
}

fn entries(rows: Vec<Value>) -> Result<Vec<ServesEntry>, String> {
    let mut providers: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for row in rows {
        let (Some(provider), Some(id)) = (row["provider"].as_str(), row["id"].as_str()) else {
            continue;
        };
        if !provider.is_empty() && !id.is_empty() {
            providers
                .entry(crate::runner::pi_model::fleet_provider(provider).into())
                .or_default()
                .insert(id.into());
        }
    }
    if providers.is_empty() {
        return Err("Pi reported no available models".into());
    }
    bounded_list(
        providers
            .into_iter()
            .map(|(provider, models)| {
                if provider == "anthropic" {
                    all_models(provider)
                } else {
                    explicit_models(provider, models, None)
                }
            })
            .collect(),
    )
    .ok_or_else(|| "Pi's model catalog exceeds the serves limit".into())
}

fn publish(state: &State, result: Result<Vec<Value>, String>, warned: &mut bool) {
    let list = result.and_then(entries).unwrap_or_else(|error| {
        if !*warned {
            tracing::warn!(target: "pi_hosted", %error, "could not read Pi's model catalog; serving only Anthropic");
            *warned = true;
        }
        vec![all_models("anthropic")]
    });
    state.replace(HARNESS, Some(list));
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[cfg(unix)]
    #[test]
    fn pi_catalog_launch_uses_its_commit_entry_with_the_same_sign_ins_and_environment() {
        use crate::pi_hosted::tests::{settings, Layout};

        let layout = Layout::new("demo");
        let home = layout.root.join("home");
        let mut settings = settings(&layout, &home, Some("012345678"));
        let version = layout.data.join("pi-extension-012345678");
        let loader = layout.root.join("loader");
        let first = layout.root.join("z-auth");
        let second = layout.root.join("a-auth");
        for dir in [&version, &loader, &first, &second] {
            std::fs::create_dir(dir).unwrap();
        }
        let catalog = version.join("catalog.ts");
        let fixed = loader.join("index.ts");
        for entry in [&catalog, &fixed] {
            std::fs::write(entry, "export default () => {};").unwrap();
        }
        settings.hosted.loader = Some(loader);
        settings.hosted.plugins = Some(vec![first.clone(), second.clone()]);
        settings.vault_relay = Some(crate::vault_relay::HostVault::Unavailable);
        let facts = Paths {
            facts: layout.data.join("facts.json"),
            models: Some(layout.data.join("models.json")),
        };
        settings.compat.update_model_paths(
            &layout.data,
            Arc::new(crate::config::LaunchConfig::default()),
            facts.clone(),
        );
        let (hosted, _) = hosted_launch(&settings);
        let journal = layout.root.join("session.jsonl");
        let probe = || {
            pi_launch_for(
                &journal,
                &settings,
                &hosted,
                "token",
                LaunchPurpose::Catalog,
            )
        };
        let head = || super::super::session_launch_for(&journal, &settings, &hosted, "token");
        let launch = probe().unwrap();
        let head_launch = head().unwrap();
        assert_eq!(
            launch.extensions,
            [catalog.clone(), first.clone(), second.clone()]
        );
        assert_eq!(head_launch.extensions, [fixed.clone(), first, second]);
        assert_eq!(launch.env, head_launch.env);
        let env: BTreeMap<_, _> = launch.env.into_iter().collect();
        assert_eq!(env["CORTEXKIT_VAULT_HOST"], "thalamus");
        assert_eq!(env[crate::model_facts::MARKER], facts.facts.as_os_str());
        assert_eq!(
            env[crate::model_facts::MODELS_PATH],
            facts.models.unwrap().as_os_str()
        );

        std::fs::remove_file(fixed).unwrap();
        assert!(head().err().unwrap().contains("has no index.ts"));
        assert!(probe().is_ok(), "a catalog must not need the loader");
        std::fs::remove_file(catalog).unwrap();
        assert!(probe().err().unwrap().contains("catalog.ts is missing"));
    }

    fn pi_list(state: &State) -> Value {
        let mut description = json!({});
        state.describe(&json!({"serves": true}), &mut description);
        description["serves"]["harnesses"][HARNESS].take()
    }

    #[test]
    fn pi_catalog_publishes_fleet_inventory_and_keeps_anthropic_all() {
        let state = State::new(|harness| harness == HARNESS);
        publish(
            &state,
            Ok(vec![
                json!({"provider": "openai-codex", "id": "second"}),
                json!({"provider": "google", "id": "antigravity-one"}),
                json!({"provider": "anthropic", "id": "one-claude"}),
                json!({"provider": "stand-in", "id": "custom"}),
                json!({"provider": "openai-codex", "id": "first"}),
                json!({"provider": "openai-codex", "id": "first"}),
                json!({"provider": "openai", "id": "api-key"}),
                json!({"provider": "deepseek"}),
                json!({"provider": "empty", "id": ""}),
            ]),
            &mut false,
        );
        assert_eq!(
            pi_list(&state),
            json!([
                {"provider": "anthropic", "models": "all"},
                {"provider": "google", "models": ["antigravity-one"]},
                {"provider": "openai", "models": ["api-key", "first", "second"]},
                {"provider": "stand-in", "models": ["custom"]},
            ])
        );
    }

    #[test]
    fn pi_catalog_failure_or_empty_inventory_restores_anthropic() {
        let state = State::new(|harness| harness == HARNESS);
        let mut warned = false;
        for failure in [Err("Pi RPC timed out".into()), Ok(vec![])] {
            publish(
                &state,
                Ok(vec![json!({"provider": "google", "id": "available"})]),
                &mut warned,
            );
            assert_eq!(
                pi_list(&state),
                json!([{"provider": "google", "models": ["available"]}])
            );
            publish(&state, failure, &mut warned);
            assert_eq!(
                pi_list(&state),
                json!([{"provider": "anthropic", "models": "all"}])
            );
            assert!(warned);
        }
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "needs real Pi 1.10.0 (PI_BIN), Node and THALAMUS_TEST_HOLDER_IMAGE; synthetic scoped auth"]
    async fn real_pi_catalog_lists_scoped_sign_in_models_and_recovers_after_timeout() {
        use crate::pi_hosted::tests::{settings, Layout};
        use crate::vault_relay::{stand_in::StandIn, vault::Service, HostVault, Relay};
        use std::{fs, path::Path};

        let layout = Layout::new("demo");
        let home = layout.root.join("home");
        fs::create_dir(&home).unwrap();
        let mut settings = settings(&layout, &home, Some("012345678"));
        let extension = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../pi-extension/thalamus")
            .canonicalize()
            .unwrap();
        std::os::unix::fs::symlink(&extension, layout.data.join("pi-extension-012345678")).unwrap();
        settings.hosted.loader = Some(extension.join("loader"));
        settings.hosted.pi = fs::canonicalize(std::env::var_os("PI_BIN").unwrap()).unwrap();
        settings.hosted.node = std::env::split_paths(&std::env::var_os("PATH").unwrap())
            .find(|dir| dir.join("node").is_file())
            .unwrap()
            .canonicalize()
            .unwrap();

        let package = layout.root.join("@cortexkit/pi-anthropic-auth");
        fs::create_dir_all(&package).unwrap();
        fs::write(
            package.join("package.json"),
            json!({"name": "@cortexkit/pi-anthropic-auth", "type": "module",
                "pi": {"extensions": ["./index.js"]}})
            .to_string(),
        )
        .unwrap();
        fs::write(package.join("index.js"), include_str!("catalog/sign-in.js")).unwrap();
        let observed = layout.root.join("observed.json");
        settings.hosted.plugins = Some(vec![package.clone()]);
        settings.hosted.env.extend([
            ("PI_OFFLINE".into(), "1".into()),
            ("PI_SKIP_VERSION_CHECK".into(), "1".into()),
            ("PI_TELEMETRY".into(), "0".into()),
            (
                "CATALOG_TEST_OBSERVED".into(),
                observed.display().to_string(),
            ),
            ("CATALOG_TEST_MODEL".into(), "before-timeout".into()),
        ]);
        let vault = StandIn::new();
        let relay = Relay::start(&settings.data, vault.clone()).unwrap();
        settings.vault_relay = Some(HostVault::Relay(relay.hosted()));

        let state = State::new(|harness| harness == HARNESS);
        let mut warned = false;
        let result = one_shot(&settings, &settings.hosted, None).await;
        let observation: Value = serde_json::from_slice(&fs::read(observed).unwrap()).unwrap();
        assert_eq!(
            observation["extensions"],
            json!([extension.join("catalog.ts"), package]),
            "inventory-only Pi loaded a session extension or loader"
        );
        assert_eq!(observation["hosted"], "thalamus");
        assert_eq!(observation["relay_env_present"], false);
        assert_eq!(observation["has_scoped_share"], true);
        assert!(!vault
            .sent(Service::Claustrum, "credential.list_scoped")
            .is_empty());
        publish(
            &state,
            Ok(result.expect("fresh Pi inventory RPC")),
            &mut warned,
        );
        assert_eq!(
            pi_list(&state),
            json!([
                {"provider": "anthropic", "models": "all"},
                {"provider": "catalog-fixture", "models": ["before-timeout"]}
            ])
        );
        assert!(!warned);
        assert!(!settings.data.join(PROBE_ID).exists());

        settings
            .hosted
            .env
            .insert("CATALOG_TEST_STALL".into(), "1".into());
        let error = one_shot(&settings, &settings.hosted, None)
            .await
            .unwrap_err();
        assert_eq!(
            error,
            super::super::super::rpc::RpcError::Timeout.to_string()
        );
        assert!(
            !settings.data.join(PROBE_ID).exists(),
            "timed-out Pi must stop"
        );
        publish(&state, Err(error), &mut warned);
        assert_eq!(
            pi_list(&state),
            json!([{"provider": "anthropic", "models": "all"}])
        );

        settings.hosted.env.remove("CATALOG_TEST_STALL");
        settings
            .hosted
            .env
            .insert("CATALOG_TEST_MODEL".into(), "after-timeout".into());
        let models = one_shot(&settings, &settings.hosted, None)
            .await
            .expect("catalog recovers on a fresh Pi");
        publish(&state, Ok(models), &mut warned);
        assert_eq!(
            pi_list(&state),
            json!([
                {"provider": "anthropic", "models": "all"},
                {"provider": "catalog-fixture", "models": ["after-timeout"]}
            ])
        );
        assert!(!settings.data.join(PROBE_ID).exists());
    }
}
