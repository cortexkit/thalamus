//! Exercise SUBC's placement safety checks on signed Mach-O module executables, using
//! only the rig's private daemon, binary destination, staging folder and stores.
use super::staging_cases::{config, no_tools_plan};
use super::*;

#[path = "macos_cases.rs"]
mod cases;
use sha2::{Digest, Sha256};
use std::os::unix::fs::PermissionsExt;

fn quote(path: &Path) -> String {
    format!("'{}'", path.to_string_lossy().replace('\'', "'\"'\"'"))
}

fn revision(binary: &Path, home: &Path) -> String {
    let line = version(binary, home);
    line.split("(commit ")
        .nth(1)
        .and_then(|tail| tail.get(..40))
        .filter(|sha| sha.bytes().all(|byte| byte.is_ascii_hexdigit()))
        .unwrap_or_else(|| panic!("a release card must name its clean full revision: {line}"))
        .to_owned()
}

fn copy_tree(source: &Path, destination: &Path) {
    assert!(Command::new("/bin/cp")
        .args(["-R", "-X"])
        .arg(source)
        .arg(destination)
        .status()
        .unwrap()
        .success());
}

struct PausedModel(ProcessIdentity);

impl PausedModel {
    fn new(mock: &Mock) -> Self {
        let identity = read_identity(mock.0.id()).unwrap().unwrap();
        assert!(signal_process(&identity, libc::SIGSTOP).unwrap());
        Self(identity)
    }
}

impl Drop for PausedModel {
    fn drop(&mut self) {
        let _ = signal_process(&self.0, libc::SIGCONT);
    }
}

impl Rig {
    fn fleet_command(&self, program: &Path) -> Command {
        let mut command = Command::new(program);
        command
            .env_clear()
            .env(
                "PATH",
                format!(
                    "{}:{}",
                    self.root.join("router").display(),
                    std::env::var("PATH").unwrap()
                ),
            )
            .env("HOME", self.root.join("home"))
            .env("TMPDIR", self.root.join("tmp"))
            .env("XDG_CONFIG_HOME", self.root.join("config"))
            .env("XDG_DATA_HOME", self.root.join("data"))
            .env("XDG_RUNTIME_DIR", self.root.join("runtime"))
            .env("XDG_CACHE_HOME", self.root.join("cache"))
            .env("XDG_STATE_HOME", self.root.join("state"))
            .env("CK_STAGING", self.root.join("staging"))
            .env("CK_BIN_DIR", self.root.join("bin"))
            .current_dir(&self.root);
        command
    }

    fn prepare_fleet(&self) {
        for name in ["router", "tmp", "staging"] {
            scratch::create_private_dir_all(&self.root.join(name)).unwrap();
        }
        let ck = staged("THALAMUS_STAGING_CK_BIN", "the pinned daemon's real ck CLI");
        let router = self.root.join("router/ck");
        std::fs::write(
            &router,
            format!(
                "#!/bin/sh\nexec {} --subc {} \"$@\"\n",
                quote(&ck),
                quote(&self.root.join("runtime/subc-connection.json"))
            ),
        )
        .unwrap();
        std::fs::set_permissions(router, std::fs::Permissions::from_mode(0o700)).unwrap();
    }

    async fn fleet_place(&self, binary: &Path, label: &str, marker: &str, placement: &str) {
        self.prepare_fleet();
        let revision = revision(binary, &self.root.join("versions/card"));
        let folder = self.root.join("staging").join(label);
        scratch::create_private_dir_all(&folder).unwrap();
        let card = folder.join(format!("ck-thalamus-harness.{}", &revision[..9]));
        std::fs::copy(binary, &card).unwrap();
        let digest = format!("{:x}", Sha256::digest(std::fs::read(&card).unwrap()));
        std::fs::write(
            card.with_extension(format!("{}.sha256", &revision[..9])),
            format!(
                "{digest}  {}\n",
                card.file_name().unwrap().to_string_lossy()
            ),
        )
        .unwrap();
        std::fs::write(
            self.root.join("staging/thalamus-harness.current"),
            format!(
                "stage={}\nrevision={revision}\nplacement={placement}\n",
                card.display()
            ),
        )
        .unwrap();
        let script = pinned_daemon::subconscious_root().join("scripts/fleet/place-module.sh");
        let helper = repo().join("scripts/stage-compatibility.sh");
        let mut command = self.fleet_command(Path::new("/bin/bash"));
        command
            .arg("-c")
            .arg(format!("source {}; stage_place \"$@\"", quote(&helper)))
            .arg("staging-placement")
            .arg(placement)
            .arg("stage_status_idle")
            .arg(script)
            .arg(MODULE_ID)
            .arg(&card)
            .args(["--dest"])
            .arg(&self.module_exe)
            .args([
                "--marker",
                marker,
                "--control",
                "thalamus-harness",
                "--tool-defs",
                "unchanged",
            ])
            .env("STAGE_IDLE_WAIT_SECONDS", "0");
        let output = tokio::task::spawn_blocking(move || command.output().unwrap())
            .await
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.success(),
            "fleet placement {label}: {}\n{stdout}\n{stderr}",
            output.status
        );
        assert!(
            stdout.contains("terminal placement: kept host processes were ended")
                || placement == "restart",
            "{stdout}\n{stderr}"
        );
        assert_eq!(
            std::fs::read(&self.module_exe).unwrap(),
            std::fs::read(&card).unwrap(),
            "placed bytes differ"
        );
        self.module().await;
    }

    async fn ck_module(&self, verb: &str) {
        self.prepare_fleet();
        let mut command = self.fleet_command(&self.root.join("router/ck"));
        command.args(["module", verb, MODULE_ID]);
        let output = tokio::task::spawn_blocking(move || command.output().unwrap())
            .await
            .unwrap();
        assert!(
            output.status.success(),
            "ck module {verb}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    fn digest_decision(&self, binary: &Path, data: &Path, configuration: &Value) -> Value {
        let path = self.root.join("candidate-config.json");
        std::fs::write(&path, configuration.to_string()).unwrap();
        let mut command = self.fleet_command(binary);
        command.env("PATH", std::env::var("PATH").unwrap());
        let output = command
            .args(["stage-compatibility", "--holders"])
            .arg(holders_dir(data))
            .arg("--data")
            .arg(data)
            .env("THALAMUS_HARNESS_CONFIG", path)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice(&output.stdout).unwrap()
    }
}

async fn active(rig: &Rig, mock: &Mock, harness: &str, session: &str, send_id: &str) -> String {
    let mut params = json!({
        "prompt": format!("HOLD_TURN {send_id}"), "send_id": send_id,
        "model": {"provider":"probe","model":"probe"},
    });
    if harness == "opencode2" {
        params["plan"] = no_tools_plan();
    }
    let sent = rig
        .session_call_for(harness, session, "session.send", params)
        .await;
    let run = sent["run_id"].as_str().expect("a run started").to_owned();
    let deadline = Instant::now() + MODULE_START;
    loop {
        let capture = Command::new("/usr/bin/curl")
            .args(["-fsS", &format!("http://127.0.0.1:{}/", mock.1)])
            .output()
            .unwrap();
        if String::from_utf8_lossy(&capture.stdout).contains(send_id) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the model never received {send_id}: {}",
            logs(&rig.root)
        );
        sleep(Duration::from_millis(100)).await;
    }
    let status = rig
        .session_call_for(harness, session, "run.status", json!({"run_id": run}))
        .await;
    assert_eq!(status["state"], "active", "{status}");
    run
}

async fn shutdown_result(rig: &Rig, harness: &str, session: &str, run: &str) {
    let result = rig
        .session_call_for(harness, session, "run.result", json!({"run_id":run}))
        .await;
    assert_eq!(result["state"], "interrupted", "{result}");
    assert_eq!(result["reason"], "runner_shutdown", "{result}");
}

async fn prime_opencode(rig: &Rig, session: &str) {
    let sent = rig
        .session_call(
            session,
            "session.send",
            json!({
                "prompt":"READY", "send_id":"prime", "model":{"provider":"probe","model":"probe"},
                "plan":no_tools_plan(),
            }),
        )
        .await;
    let run = sent["run_id"].as_str().expect("initial run");
    let deadline = Instant::now() + MODULE_START;
    loop {
        let result = rig
            .session_call(session, "run.status", json!({"run_id":run}))
            .await;
        if result["state"] == "completed" {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "initial finite run did not finish: {result}"
        );
        sleep(Duration::from_millis(100)).await;
    }
}

fn live_opencode_servers(data: &Path) -> usize {
    fn visit(dir: &Path, pids: &mut std::collections::BTreeSet<u32>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                visit(&path, pids);
            } else if entry
                .file_name()
                .to_string_lossy()
                .starts_with("opencode-host-")
                && path.extension().is_some_and(|ext| ext == "json")
            {
                let Some(record) = std::fs::read(&path)
                    .ok()
                    .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
                else {
                    continue;
                };
                let Ok(identity) =
                    serde_json::from_value::<ProcessIdentity>(record["process"].clone())
                else {
                    continue;
                };
                if read_identity(identity.pid).ok().flatten().as_ref() == Some(&identity) {
                    pids.insert(identity.pid);
                }
            }
        }
    }
    let mut pids = Default::default();
    visit(data, &mut pids);
    pids.len()
}

fn crossing(rig: &Rig, target: &Path) {
    let running = revision(&rig.module_exe, &rig.root.join("versions/running"));
    let incoming = revision(target, &rig.root.join("versions/incoming"));
    let output = Command::new("/bin/bash")
        .arg("-c")
        .arg(format!(
            "source {}; repo=$1; shift; stage_crosses_slice_two \"$repo\" \"$@\" \"$(stage_boundary \"$repo\")\"",
            quote(&repo().join("scripts/stage-compatibility.sh"))
        ))
        .arg("crossing")
        .arg(repo())
        .arg(running)
        .arg(incoming)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "crossing was not marked terminal-only: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs signed release cards, the pinned daemon/ck and real macOS hosts"]
async fn fleet_terminal_upgrade_and_rollback_seal_turns_and_a_later_restart_keeps_the_host() {
    let old = staged("THALAMUS_PRE_SLICE_2_BIN", "production rollback card");
    let current = staged(
        "THALAMUS_STAGING_MODULE_BIN",
        "signed holder-era release card",
    );
    let mock = Mock::start();
    let mut configuration = config(&mock);
    configuration["pi"] = pi_config()["pi"].clone();
    let old_root = PathBuf::from(
        std::env::var_os("THALAMUS_PRE_SLICE_2_ROOT").expect("clean production source"),
    );
    configuration["opencode2"]["plugin"] = json!(old_root.join("opencode2-plugin/thalamus"));
    let rig = Rig::start_binary(
        "fleet-crossing",
        configuration.clone(),
        json!({}),
        Some(old.clone()),
    )
    .await;
    let old_config = std::fs::read(rig.root.join("harness.json")).unwrap();
    let first = active(&rig, &mock, "opencode2", "crossing", "before-upgrade").await;
    let paused = PausedModel::new(&mock);
    crossing(&rig, &current);
    let new_plugin = rig.root.join("holder-era-plugin");
    copy_tree(&repo().join("opencode2-plugin/thalamus"), &new_plugin);
    configuration["opencode2"]["plugin"] = json!(new_plugin);
    configuration["carry_containment"] = json!(true);
    std::fs::write(rig.root.join("harness.json"), configuration.to_string()).unwrap();
    rig.fleet_place(&current, "upgrade", "thalamus-holder/1", "terminal")
        .await;
    drop(paused);
    shutdown_result(&rig, "opencode2", "crossing", &first).await;
    let (data, _) = rig.opencode_record().await;
    let head = rig.add_head(&data, &mock, "demo");
    let pi = head.running().await;
    let old_extension = extension_for(&data, &old, &rig.root.join("versions/old"));
    copy_tree(&old_root.join("pi-extension/thalamus"), &old_extension);
    std::os::unix::fs::symlink(
        repo().join("pi-extension/thalamus/node_modules"),
        old_extension.join("node_modules"),
    )
    .unwrap();
    let later = active(&rig, &mock, "opencode2", "crossing", "after-upgrade").await;
    let _paused = PausedModel::new(&mock);
    let (_, before) = rig.opencode_record().await;
    let module = rig.module().await;
    let daemon = read_identity(rig.daemon_pid()).unwrap().unwrap();
    rig.ck_module("restart").await;
    rig.module_other_than(Some(&module)).await;
    let (_, after) = rig.opencode_record().await;
    assert_eq!(after.host, before.host);
    assert_eq!(after.holder.identity, before.holder.identity);
    assert_eq!(read_identity(daemon.pid).unwrap(), Some(daemon));
    assert_eq!(
        rig.session_call("crossing", "run.status", json!({"run_id":later}))
            .await["state"],
        "active"
    );
    crossing(&rig, &old);
    std::fs::write(rig.root.join("harness.json"), old_config).unwrap();
    rig.fleet_place(&old, "rollback", "none", "terminal").await;
    shutdown_result(&rig, "opencode2", "crossing", &later).await;
    for identity in held_processes(&pi)
        .into_iter()
        .chain(held_processes(&before))
    {
        assert!(
            proven_gone(&identity),
            "holder-era process survived rollback: {identity:?}"
        );
    }
    let deadline = Instant::now() + MODULE_START;
    while live_opencode_servers(&data) != 1 {
        assert!(
            Instant::now() < deadline,
            "rollback did not start exactly one server: {}",
            logs(&rig.root)
        );
        sleep(Duration::from_millis(100)).await;
    }
}

fn extension_for(data: &Path, binary: &Path, home: &Path) -> PathBuf {
    data.join(format!("pi-extension-{}", &revision(binary, home)[..9]))
}

/// A finite send on `session` of `harness` as `send_id`, answered by the model at once:
/// its run, once it completed.
async fn finite_send(rig: &Rig, harness: &str, session: &str, send_id: &str) -> Value {
    let mut params = json!({
        "prompt": "READY", "send_id": send_id,
        "model": {"provider": "probe", "model": "probe"},
    });
    if harness == "opencode2" {
        params["plan"] = no_tools_plan();
    }
    let sent = rig
        .session_call_for(harness, session, "session.send", params)
        .await;
    let run = sent["run_id"]
        .as_str()
        .unwrap_or_else(|| panic!("{send_id} started no run: {sent}"))
        .to_owned();
    let settled = cases::settled(rig, harness, session, &run).await;
    assert_eq!(settled["state"], "completed", "{send_id}: {settled}");
    settled
}

/// The run's result once it has ended.
async fn ended(rig: &Rig, harness: &str, session: &str, run: &str) -> Value {
    cases::settled(rig, harness, session, run).await;
    rig.session_call_for(harness, session, "run.result", json!({"run_id": run}))
        .await
}

/// The OpenCode 2 server's holder record once a module instance after `before`'s has
/// attached to it.
async fn opencode_after(rig: &Rig, before: &HolderRecord) -> HolderRecord {
    let deadline = Instant::now() + MODULE_START;
    loop {
        let (_, record) = rig.opencode_record().await;
        if record.highest_generation > before.highest_generation {
            return record;
        }
        assert!(
            Instant::now() < deadline,
            "no later instance attached to the OpenCode 2 server: {}",
            logs(&rig.root)
        );
        sleep(Duration::from_millis(100)).await;
    }
}

/// A card whose OpenCode 2 plugin differs is placed with a restart, not a terminal stop:
/// its staging answer is `restart` and names the server in `replaced`. The new build's
/// start replaces the server alone (its process changes; the Pi head's doesn't), the
/// server's turn ends `plugin_replaced` and its next send works, and a Pi turn in flight
/// across the restart goes on and completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs two signed holder-era release cards, the pinned daemon/ck and real macOS hosts"]
async fn fleet_changed_opencode_plugin_replaces_only_the_server_and_a_pi_turn_goes_on() {
    let current = staged("THALAMUS_STAGING_MODULE_BIN", "signed holder-era card");
    let next = staged(
        "THALAMUS_STAGING_NEXT_BIN",
        "a distinct clean build of the same holder-era source",
    );
    let mock = Mock::start();
    let mut startup = config(&mock);
    startup["pi"] = pi_config()["pi"].clone();
    let rig = Rig::start_binary("fleet-oc-plugin", startup, json!({}), Some(current)).await;
    // The configuration as the rig placed it: on macOS the module can read only the rig's
    // private copies of the plugin and Node, so the next build's configuration starts from
    // this one and changes only the plugin or extension under test.
    let mut configuration: Value =
        serde_json::from_slice(&std::fs::read(rig.root.join("harness.json")).unwrap()).unwrap();
    prime_opencode(&rig, "plugin-change").await;
    let (data, before) = rig.opencode_record().await;
    let (head, pi, session) = cases::hosted_pi(&rig, &mock, "demo").await;
    let oc_run = active(&rig, &mock, "opencode2", "plugin-change", "old-plugin").await;
    let pi_run = active(&rig, &mock, "pi", &session, "pi-across").await;
    let paused = PausedModel::new(&mock);
    let plugin = rig.root.join("new-opencode-plugin");
    copy_tree(&repo().join("opencode2-plugin/thalamus"), &plugin);
    use std::io::Write;
    std::fs::OpenOptions::new()
        .append(true)
        .open(plugin.join("index.ts"))
        .unwrap()
        .write_all(b"\n// A new sealed plugin generation.\n")
        .unwrap();
    configuration["opencode2"]["plugin"] = json!(plugin);
    // The next build's Pi extension, unchanged: the head is adopted as it runs.
    let extension = extension_for(&data, &next, &rig.root.join("versions/next"));
    copy_tree(&repo().join("pi-extension/thalamus"), &extension);
    // Judged before the placement, as an operator does; its members are checked after
    // the restart, so a wrong decision shows first in what it does to the turns.
    let decision = rig.digest_decision(&next, &data, &configuration);
    assert_eq!(rig.opencode_record().await.1, before);
    configuration["carry_containment"] = json!(true);
    std::fs::write(rig.root.join("harness.json"), configuration.to_string()).unwrap();
    rig.fleet_place(&next, "changed-oc-plugin", "none", "restart")
        .await;

    // The Pi head is adopted by the new instance as it runs, its turn still in flight.
    let kept = head
        .until("the new instance to adopt the Pi head", 90, |record| {
            record.highest_generation > pi.highest_generation
        })
        .await;
    assert_eq!(
        rig.session_call_for("pi", &session, "run.status", json!({"run_id": pi_run}))
            .await["state"],
        "active",
        "the Pi turn didn't survive the restart"
    );
    assert_eq!(kept.host, pi.host, "the Pi head was replaced too");
    assert_eq!(kept.holder.identity, pi.holder.identity);
    // The server alone was replaced, with the new plugin.
    let after = opencode_after(&rig, &before).await;
    assert_ne!(after.host, before.host, "the server wasn't replaced");
    for identity in held_processes(&before) {
        assert!(
            proven_gone(&identity),
            "the replaced server survived: {identity:?}"
        );
    }
    assert_eq!(
        after.plugin.digest,
        thalamus_harness_module::holder::digest::content_digest(&plugin).unwrap()
    );
    let result = ended(&rig, "opencode2", "plugin-change", &oc_run).await;
    assert_eq!(result["state"], "interrupted", "{result}");
    assert_eq!(result["reason"], "plugin_replaced", "{result}");
    drop(paused);
    cases::release_model(&mock);
    let finished = ended(&rig, "pi", &session, &pi_run).await;
    assert_eq!(finished["state"], "completed", "{finished}");
    finite_send(&rig, "opencode2", "plugin-change", "after-replace").await;

    assert_eq!(decision["placement"], "restart", "{decision}");
    let replaced = decision["replaced"].as_array().unwrap();
    assert_eq!(replaced.len(), 1, "{decision}");
    assert!(
        replaced[0].as_str().unwrap().starts_with("opencode2:"),
        "{decision}"
    );
    assert!(
        decision["digests"].as_array().unwrap().is_empty(),
        "{decision}"
    );
}

/// A card whose Pi extension differs is placed with a restart: its staging answer is
/// `restart` and names the Pi head in `replaced`. The new build's start replaces that
/// head's Pi alone (its process changes; the OpenCode 2 server's doesn't), the head's turn
/// ends `plugin_replaced` and its next send works, and an OpenCode 2 turn in flight across
/// the restart goes on and completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs two signed holder-era release cards, the pinned daemon/ck and real macOS hosts"]
async fn fleet_changed_pi_extension_replaces_only_the_pi_and_an_opencode_turn_goes_on() {
    let current = staged("THALAMUS_STAGING_MODULE_BIN", "signed holder-era card");
    let next = staged(
        "THALAMUS_STAGING_NEXT_BIN",
        "a distinct clean build of the same holder-era source",
    );
    let mock = Mock::start();
    let mut startup = config(&mock);
    startup["pi"] = pi_config()["pi"].clone();
    let rig = Rig::start_binary("fleet-pi-plugin", startup, json!({}), Some(current)).await;
    // The configuration as the rig placed it: on macOS the module can read only the rig's
    // private copies of the plugin and Node, so the next build's configuration starts from
    // this one and changes only the plugin or extension under test.
    let mut configuration: Value =
        serde_json::from_slice(&std::fs::read(rig.root.join("harness.json")).unwrap()).unwrap();
    prime_opencode(&rig, "extension-change").await;
    let (data, server) = rig.opencode_record().await;
    let (head, before, session) = cases::hosted_pi(&rig, &mock, "demo").await;
    let pi_run = active(&rig, &mock, "pi", &session, "old-extension").await;
    let oc_run = active(&rig, &mock, "opencode2", "extension-change", "oc-across").await;
    let paused = PausedModel::new(&mock);
    let extension = extension_for(&data, &next, &rig.root.join("versions/next"));
    copy_tree(&repo().join("pi-extension/thalamus"), &extension);
    use std::io::Write;
    std::fs::OpenOptions::new()
        .append(true)
        .open(extension.join("index.ts"))
        .unwrap()
        .write_all(b"\n// A new sealed extension generation.\n")
        .unwrap();
    // Judged before the placement, as an operator does; its members are checked after
    // the restart, so a wrong decision shows first in what it does to the turns.
    let decision = rig.digest_decision(&next, &data, &configuration);
    assert_eq!(head.record().unwrap(), before);
    configuration["carry_containment"] = json!(true);
    std::fs::write(rig.root.join("harness.json"), configuration.to_string()).unwrap();
    rig.fleet_place(&next, "changed-pi-extension", "none", "restart")
        .await;

    // The server is adopted by the new instance as it runs, its turn still in flight.
    let kept = opencode_after(&rig, &server).await;
    assert_eq!(
        rig.session_call("extension-change", "run.status", json!({"run_id": oc_run}))
            .await["state"],
        "active",
        "the OpenCode 2 turn didn't survive the restart"
    );
    assert_eq!(
        kept.host, server.host,
        "the OpenCode 2 server was replaced too"
    );
    assert_eq!(kept.holder.identity, server.holder.identity);
    // The head's Pi alone was replaced, with the new extension.
    let after = head
        .until("the new build's fresh Pi", 90, |record| {
            record.highest_generation > before.highest_generation && record.host != before.host
        })
        .await;
    for identity in held_processes(&before) {
        assert!(
            proven_gone(&identity),
            "the replaced Pi survived: {identity:?}"
        );
    }
    assert_eq!(
        after.plugin.digest,
        thalamus_harness_module::holder::digest::content_digest(&extension).unwrap()
    );
    let result = ended(&rig, "pi", &session, &pi_run).await;
    assert_eq!(result["state"], "interrupted", "{result}");
    assert_eq!(result["reason"], "plugin_replaced", "{result}");
    drop(paused);
    cases::release_model(&mock);
    let finished = ended(&rig, "opencode2", "extension-change", &oc_run).await;
    assert_eq!(finished["state"], "completed", "{finished}");
    finite_send(&rig, "pi", &session, "after-replace").await;

    assert_eq!(decision["placement"], "restart", "{decision}");
    let replaced = decision["replaced"].as_array().unwrap();
    assert_eq!(replaced.len(), 1, "{decision}");
    assert!(
        replaced[0].as_str().unwrap().starts_with("pi-demo:"),
        "{decision}"
    );
    assert!(
        decision["digests"].as_array().unwrap().is_empty(),
        "{decision}"
    );
}
