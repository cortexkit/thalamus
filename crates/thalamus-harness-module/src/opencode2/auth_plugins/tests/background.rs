use super::*;
use std::{fs, os::unix::fs::PermissionsExt, time::Duration};
use thalamus_harness::process_identity::{proven_gone, read_identity};
use thalamus_holder::record::{read_record, record_path};

const WAIT: Duration = Duration::from_secs(8);
const FAKE_OPENCODE: &[u8] =
    include_bytes!("../../../../../thalamus-harness-opencode/src/host/fake_opencode.py");

struct Rig {
    root: tempfile::TempDir,
    host: Arc<Opencode2Host>,
    original: HolderRecord,
}

impl Rig {
    async fn new(with_login: bool) -> Self {
        Self::start(with_login, false).await
    }

    async fn start(with_login: bool, with_model_facts: bool) -> Self {
        use crate::model_facts::publish_test_version;

        let root = tempfile::tempdir().unwrap();
        let path = root.path();
        let (_, ledger) = crate::tests::open(&path.join("store.db"));
        let executable = path.join("opencode");
        fs::write(&executable, FAKE_OPENCODE).unwrap();
        fs::set_permissions(&executable, fs::Permissions::from_mode(0o700)).unwrap();
        for plugin in ["bridge", "auth-old", "auth-new"] {
            fs::create_dir(path.join(plugin)).unwrap();
            fs::write(path.join(plugin).join("index.ts"), "export default {};").unwrap();
        }
        if with_model_facts {
            let accessor = path.join("bridge").join(VAULT_ACCESSOR_PLUGIN);
            fs::create_dir(&accessor).unwrap();
            fs::write(accessor.join("index.ts"), "export default {};").unwrap();
        }
        let mut config = Config {
            executable,
            plugin: path.join("bridge"),
            loader: None,
            providers: json!({}),
            fork_tools: false,
            worker_server: false,
            drain_max_minutes: crate::config::default_drain_max_minutes(),
            hosts: serde_json::from_value(if with_login {
                json!({"logins":[{"provider":"anthropic","method":"test-login"}]})
            } else {
                json!({})
            })
            .unwrap(),
        };
        config.hosts.plugins = vec![path.join("auth-old")];
        let secrets = crate::module_secrets::Secrets::in_memory();
        let model_compat = |config: &Config| {
            crate::wire::start_compat(
                path,
                Arc::new(crate::config::LaunchConfig {
                    model_facts_enabled: true,
                    opencode2: Some(config.clone()),
                    ..Default::default()
                }),
            )
        };
        let old = Opencode2Host::new(ledger.clone(), config.clone(), path);
        if with_model_facts {
            publish_test_version(path, 42, true);
            old.set_compat(model_compat(&config));
            old.set_vault_relay(crate::vault_relay::HostVault::Unavailable);
        }
        let _ = old
            .seams
            .machine_config
            .set(machine_config::Paths::under(path));
        old.set_generation(1);
        old.set_secrets(secrets.clone());
        options(
            path,
            if with_login {
                json!({"logins":{"anthropic":{"test-login":"complete"}}})
            } else {
                json!({})
            },
        );
        if let Err(error) = old.start_server().await {
            let log = thalamus_holder::record::host_log_path(
                &thalamus_holder::holders_dir(path),
                held::HOST_ID,
            );
            panic!(
                "start the original server: {error}; host log: {:?}",
                fs::read_to_string(log)
            );
        }
        let original = old.holder_record().unwrap().unwrap();
        old.release().await;

        config.hosts.plugins = vec![path.join("auth-new")];
        let compat = if with_model_facts {
            publish_test_version(path, 43, true);
            model_compat(&config)
        } else {
            let facts = launch_facts(&config, false).unwrap();
            let mut compat = compat(path, &facts);
            compat.digests.get_mut(held::HOST_ID).unwrap().plugin =
                Ok(original.plugin.digest.clone());
            assert_eq!(compat.verdict(&original), Verdict::Adopt);
            compat
        };
        let host = Arc::new(Opencode2Host::new(ledger, config, path));
        if with_model_facts {
            host.set_vault_relay(crate::vault_relay::HostVault::Unavailable);
        }
        let _ = host
            .seams
            .machine_config
            .set(machine_config::Paths::under(path));
        let _ = host.this.set(Arc::downgrade(&host));
        host.set_generation(2);
        host.set_compat(compat);
        host.set_secrets(secrets);
        Self {
            root,
            host,
            original,
        }
    }

    fn options(&self, overrides: Value) {
        options(self.root.path(), overrides);
    }

    async fn adopt(&self) {
        self.host
            .start_server()
            .await
            .expect("adopt the original server");
        assert_eq!(
            self.host.holder_record().unwrap().unwrap().holder.identity,
            self.original.holder.identity
        );
    }

    async fn marker(&self, name: &str, ready: impl Fn(&str) -> bool) -> PathBuf {
        tokio::time::timeout(WAIT, async {
            loop {
                for dir in fs::read_dir(self.root.path()).unwrap() {
                    let dir = dir.unwrap();
                    if !dir
                        .file_name()
                        .to_string_lossy()
                        .starts_with(abandoned::PREFIX)
                    {
                        continue;
                    }
                    let path = dir.path().join(ServerRole::Heads.handle_id()).join(name);
                    if fs::read_to_string(&path).is_ok_and(|value| ready(&value)) {
                        return path;
                    }
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("the trial did not produce {name}"))
    }

    fn config_path(&self) -> PathBuf {
        self.host.state_dir.join("opencode.json")
    }

    async fn shutdown(&self) {
        tokio::time::timeout(WAIT, self.host.shutdown())
            .await
            .expect("stop the live server and trial");
    }
}

fn options(root: &Path, mut overrides: Value) {
    overrides["version"] = json!("2.5.1");
    overrides["plugin_entry"] = json!("index.ts");
    fs::write(root.join("options.json"), overrides.to_string()).unwrap();
}

fn trial_root(marker: &Path) -> &Path {
    marker.parent().unwrap().parent().unwrap()
}

fn trial_record(root: &Path) -> Option<HolderRecord> {
    read_record(&record_path(
        &thalamus_holder::holders_dir(root),
        held::HOST_ID,
    ))
    .unwrap()
}

#[tokio::test]
async fn the_fake_opencode_listener_does_not_need_reverse_dns() {
    use tokio::io::{AsyncBufReadExt, BufReader};

    const WITHOUT_DNS: &str = r#"
import runpy
import socket
import sys

def forbidden(*args):
    raise RuntimeError('the loopback fixture tried to resolve a hostname')

socket.getfqdn = forbidden
runpy.run_path(sys.argv.pop(1), run_name='__main__')
"#;
    let root = tempfile::tempdir().unwrap();
    let executable = root.path().join("opencode");
    fs::write(&executable, FAKE_OPENCODE).unwrap();
    options(root.path(), json!({}));
    let home = root.path().join("home");
    fs::create_dir(&home).unwrap();
    let mut child = tokio::process::Command::new("python3")
        .args(["-c", WITHOUT_DNS])
        .arg(executable)
        .args(["serve", "--hostname", "127.0.0.1", "--port", "0"])
        .env("HOME", home)
        .env("OPENCODE_PASSWORD", "fixture")
        .env_remove("THALAMUS_BRIDGE_TOKEN_FD")
        .stdout(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let line = tokio::time::timeout(WAIT, lines.next_line())
        .await
        .expect("the loopback fixture took too long to announce its port")
        .unwrap()
        .expect("the loopback fixture exited before announcing its port");
    assert!(
        line.starts_with("server listening on http://127.0.0.1:"),
        "{line}"
    );
    child.kill().await.unwrap();
}

#[tokio::test]
async fn adoption_returns_while_the_auth_plugin_trial_launch_is_blocked() {
    let rig = Rig::new(false).await;
    rig.options(json!({"bind_gate":true}));
    let host = rig.host.clone();
    let mut adoption = tokio::spawn(async move { host.start_server().await });
    let marker = rig.marker("told_port", |port| !port.is_empty()).await;
    let holder = trial_record(trial_root(&marker)).unwrap().holder.identity;
    let adopted = match tokio::time::timeout(WAIT, &mut adoption).await {
        Ok(result) => {
            result.unwrap().expect("adopt the original server");
            rig.adopt().await;
            assert_eq!(rig.host.auth_plugin_trials.lock().unwrap().len(), 1);
            true
        }
        Err(_) => {
            fs::write(marker.with_file_name("bind_gate"), "").unwrap();
            adoption.await.unwrap().expect("adopt once the gate opens");
            false
        }
    };
    rig.shutdown().await;
    assert!(proven_gone(&holder));
    assert!(
        adopted,
        "adoption waited for the blocked sign-in plugin trial launch"
    );
}

#[tokio::test]
async fn auth_plugin_trial_applies_the_config_only_after_it_passes() {
    let rig = Rig::new(false).await;
    rig.options(json!({"bind_gate":true}));
    let before = fs::read(rig.config_path()).unwrap();
    rig.adopt().await;
    let marker = rig.marker("told_port", |port| !port.is_empty()).await;
    assert_eq!(fs::read(rig.config_path()).unwrap(), before);
    fs::write(marker.with_file_name("bind_gate"), "").unwrap();
    rig.host.wait_for_auth_plugin_trials().await;
    assert!(!trial_root(&marker).exists());
    let after = fs::read_to_string(rig.config_path()).unwrap();
    assert!(
        after.contains("auth-new") && !after.contains("auth-old"),
        "{after}"
    );
    let facts = read(rig.root.path(), &rig.original).unwrap().unwrap();
    assert_eq!(facts.state, State::Applied);
    assert!(!facts.needs_update(&launch_facts(&rig.host.config, false).unwrap()));
    rig.shutdown().await;
}

#[tokio::test]
async fn auth_plugin_trial_with_newer_model_facts_records_the_held_launch() {
    let rig = Rig::start(false, true).await;
    let root = rig.root.path();
    let holders = thalamus_holder::holders_dir(root);
    let old_paths = crate::model_facts::held::read(&holders, &rig.original).unwrap();
    assert_ne!(rig.host.compat().model_paths(), Some(old_paths.clone()));
    let before = read(root, &rig.original).unwrap().unwrap();

    rig.adopt().await;
    rig.host.wait_for_auth_plugin_trials().await;
    let config = fs::read_to_string(rig.config_path()).unwrap();
    let after = read(root, &rig.original).unwrap().unwrap();
    let paths = crate::model_facts::held::read(&holders, &rig.original);
    rig.shutdown().await;

    assert!(
        config.contains("auth-new") && !config.contains("auth-old"),
        "{config}"
    );
    assert_eq!(after.state, State::Applied);
    assert_eq!(
        after.facts["auth_plugins"][0]["path"],
        json!(root.join("auth-new"))
    );
    assert_eq!(after.facts["env"], before.facts["env"]);
    assert_ne!(after.held_digest(), before.held_digest());
    assert_eq!(paths, Some(old_paths));
}

#[tokio::test]
async fn auth_plugin_trial_does_not_apply_to_a_replacement_holder() {
    let rig = Rig::new(false).await;
    rig.options(json!({"bind_gate":true}));
    rig.adopt().await;
    let marker = rig.marker("told_port", |port| !port.is_empty()).await;
    rig.options(json!({}));
    rig.host
        .restart_server()
        .await
        .expect("launch the replacement server");
    let replacement = rig.host.holder_record().unwrap().unwrap();
    assert_ne!(replacement.holder.identity, rig.original.holder.identity);
    let sidecar = path(rig.root.path(), held::HOST_ID);
    let facts = fs::read(&sidecar).unwrap();
    let config = fs::read_to_string(rig.config_path()).unwrap();
    assert!(config.contains("auth-new"), "{config}");
    // Distinguish the live config from the trial's copy even when the plugins match.
    fs::write(rig.config_path(), format!("{config}\n")).unwrap();
    let live_config = fs::read(rig.config_path()).unwrap();
    fs::write(marker.with_file_name("bind_gate"), "").unwrap();
    rig.host.wait_for_auth_plugin_trials().await;
    assert!(!trial_root(&marker).exists());
    assert_eq!(fs::read(&sidecar).unwrap(), facts);
    assert_eq!(fs::read(rig.config_path()).unwrap(), live_config);
    rig.shutdown().await;
}

#[tokio::test]
async fn shutdown_stops_the_polling_auth_plugin_trial_without_applying_it() {
    let rig = Rig::new(false).await;
    rig.options(json!({"hide_plugin":"auth-new"}));
    let before = fs::read(rig.config_path()).unwrap();
    rig.adopt().await;
    // The bridge is active on the first listing. The following listing is the trial
    // polling for the sign-in plugin, which this stand-in never lists.
    let marker = rig
        .marker("plugin_hidden_count", |n| {
            n.parse::<u32>().is_ok_and(|n| n >= 2)
        })
        .await;
    let root = trial_root(&marker);
    let record = trial_record(root).unwrap();
    assert!(!proven_gone(&record.holder.identity));
    rig.shutdown().await;
    assert!(proven_gone(&record.holder.identity));
    assert!(proven_gone(&record.host.unwrap().identity));
    assert!(!root.exists());
    assert_eq!(fs::read(rig.config_path()).unwrap(), before);
}

#[tokio::test]
async fn shutdown_reaps_the_auth_plugin_trial_login_before_launching_a_holder() {
    let rig = Rig::new(true).await;
    let launch_evidence = rig.root.path().join("trial-server-started");
    rig.options(json!({"logins":{"anthropic":{"test-login":"hold"}},
        "launch_evidence":launch_evidence}));
    let before = fs::read(rig.config_path()).unwrap();
    rig.adopt().await;
    let marker = rig.marker("login_pid", |pid| !pid.is_empty()).await;
    let pid = fs::read_to_string(&marker).unwrap().parse().unwrap();
    let child = read_identity(pid)
        .unwrap()
        .expect("the login is still running");
    let root = trial_root(&marker);
    assert!(trial_record(root).is_none());
    rig.shutdown().await;
    assert!(proven_gone(&child));
    assert!(!launch_evidence.exists());
    assert!(!root.exists());
    assert_eq!(fs::read(rig.config_path()).unwrap(), before);
}
