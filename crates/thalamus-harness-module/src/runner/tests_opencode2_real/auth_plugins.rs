use super::*;
use crate::tests::loader_versions::Versions;
use std::path::{Path, PathBuf};

fn auth(root: &Path, name: &str, fails: bool) -> PathBuf {
    let plugin = root.join(name);
    std::fs::create_dir_all(&plugin).unwrap();
    std::fs::write(
        plugin.join("package.json"),
        r#"{"type":"module","main":"index.mjs"}"#,
    )
    .unwrap();
    let failure = if fails {
        "throw new Error('AUTH_PLUGIN_LOAD_FAILED');"
    } else {
        ""
    };
    std::fs::write(
        plugin.join("index.mjs"),
        format!(
            r#"
import {{appendFileSync}} from 'node:fs';
function note(event, directory) {{
  appendFileSync(process.env.AUTH_SWAP_REPORT, JSON.stringify({{
    name:{name:?}, event, directory, pid:process.pid, config:process.env.OPENCODE_CONFIG
  }}) + '\n');
}}
note('import');
{failure}
export default {{id:'test-auth', async setup(ctx) {{
  note('setup', ctx.location.directory);
  await ctx.session.hook('prompt', () => note('prompt', ctx.location.directory));
}}}};
"#
        ),
    )
    .unwrap();
    plugin
}

fn rows(report: &Path) -> Vec<Value> {
    std::fs::read_to_string(report)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn test_servers(report: &Path, name: &str, live_pid: &Value) -> Vec<Value> {
    let rows: Vec<_> = rows(report)
        .into_iter()
        .filter(|r| r["name"] == name && r["pid"] != *live_pid)
        .collect();
    assert!(
        !rows.is_empty(),
        "candidate plugin never ran in a throwaway server"
    );
    for row in &rows {
        let config = Path::new(row["config"].as_str().unwrap());
        let test_root = config.parent().unwrap().parent().unwrap();
        assert!(
            test_root
                .file_name()
                .unwrap()
                .to_str()
                .unwrap()
                .starts_with("auth-plugin-check-"),
            "{row}"
        );
        assert!(
            !test_root.exists(),
            "test server tree was not removed: {row}"
        );
        assert_ne!(row["event"], "prompt", "the test server must run no agents");
    }
    rows
}

async fn turn(rig: &Rig, binding: &super::super::Binding, id: &str) {
    let status = rig
        .turn(
            binding,
            json!({"prompt":"Say hello", "send_id":id,"model":model()}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
}

async fn rig(
    label: &str,
    plugin: PathBuf,
    report: &Path,
    versions: &Versions,
    with_model_facts: bool,
) -> Rig {
    Rig::start_configured_host(
        label,
        None,
        crate::opencode2::Hosts {
            plugins: vec![plugin],
            env: [("AUTH_SWAP_REPORT".into(), report.display().to_string())].into(),
            ..Default::default()
        },
        false,
        with_model_facts.then_some(false),
        (Some(versions.loader.clone()), Some(versions.a.clone())),
        |root, _| {
            if with_model_facts {
                crate::model_facts::publish_test_version(root, 42, true);
            }
        },
    )
    .await
}

fn configured_plugin(rig: &Rig, plugin: &Path) -> bool {
    let settings: Value = serde_json::from_slice(
        &std::fs::read(rig.root.join("opencode2-server/opencode.json")).unwrap(),
    )
    .unwrap();
    settings["plugin"]
        .as_array()
        .unwrap()
        .iter()
        .any(|p| p.as_str().unwrap().ends_with(plugin.to_str().unwrap()))
}

async fn loaded(rig: &Rig, plugin: &Path) {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(15);
    loop {
        let listing = server_api(rig, "GET", "/api/plugin", None);
        if crate::plugin_swap::active(&listing, plugin) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "plugin not reloaded: {listing}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.5.1 in THALAMUS_OPENCODE2_BIN and THALAMUS_TEST_HOLDER_IMAGE; real loader and loopback model"]
async fn real_opencode2_auth_plugins_update_and_rollback_keep_the_server() {
    let folder = crate::tests::scratch::scratch("auth-swap-plugins");
    let report = folder.join("report.jsonl");
    let a = auth(&folder, "a", false);
    let b = auth(&folder, "b", false);
    let versions = Versions::new("opencode2-plugin");
    let mut rig = rig("auth-swap", a.clone(), &report, &versions, true).await;
    // A shipped build's host has no vault until the module sets one. The throwaway test
    // server is built inside the update, so it must bring its own.
    crate::opencode2::start_without_a_vault(&rig.root);
    let binding = rig.binding("ses_auth_swap");
    turn(&rig, &binding, "one").await;
    let pid = server_api(&rig, "GET", "/api/info", None)["pid"].clone();
    assert!(pid.as_u64().unwrap() > 0);
    let holder_path = rig.root.join("holders/opencode2.json");
    let original: Value = serde_json::from_slice(&std::fs::read(&holder_path).unwrap()).unwrap();
    let holders = thalamus_holder::holders_dir(&rig.root);
    let old = crate::model_facts::held::read(&holders, &held_record(&rig)).unwrap();
    let newest = crate::model_facts::publish_test_version(&rig.root, 43, true);
    assert_ne!(old, newest);
    rig.config.hosts.plugins = vec![b.clone()];
    rig.restart_keeping_hosts(None).await.unwrap();
    rig.running.host().wait_for_auth_plugin_trials().await;
    assert_eq!(server_api(&rig, "GET", "/api/info", None)["pid"], pid);
    test_servers(&report, "b", &pid);
    assert!(configured_plugin(&rig, &b));
    loaded(&rig, &b).await;
    turn(&rig, &binding, "two").await;
    assert!(rows(&report)
        .iter()
        .any(|r| r["name"] == "b" && r["event"] == "prompt" && r["pid"] == pid));
    assert!(rig.running.host().sign_in_health_reason().is_none());
    let after: Value = serde_json::from_slice(&std::fs::read(&holder_path).unwrap()).unwrap();
    assert_eq!(after["launch_digest"], original["launch_digest"]);
    assert_eq!(after["holder"], original["holder"]);
    assert_eq!(
        crate::model_facts::held::read(&holders, &held_record(&rig)),
        Some(old.clone())
    );
    #[cfg(target_os = "linux")]
    crate::model_facts::assert_process_paths(
        pid.as_u64().unwrap() as u32,
        &rig.running.host().own_paths(&old),
    );
    // A second start with B must use the accepted sidecar rather than test B again.
    let count = test_servers(&report, "b", &pid).len();
    rig.restart_keeping_hosts(None).await.unwrap();
    rig.running.host().wait_for_auth_plugin_trials().await;
    assert_eq!(test_servers(&report, "b", &pid).len(), count);
    rig.config.hosts.plugins = vec![a.clone()];
    rig.restart_keeping_hosts(None).await.unwrap();
    rig.running.host().wait_for_auth_plugin_trials().await;
    assert_eq!(server_api(&rig, "GET", "/api/info", None)["pid"], pid);
    test_servers(&report, "a", &pid);
    assert!(
        configured_plugin(&rig, &a),
        "rollback matched the stale holder digest instead of rewriting B"
    );
    loaded(&rig, &a).await;
    turn(&rig, &binding, "three").await;
    assert!(rows(&report)
        .iter()
        .rev()
        .find(|r| r["event"] == "prompt" && r["pid"] == pid)
        .is_some_and(|r| r["name"] == "a"));
    rig.running.shutdown().await;
}

/// A server an earlier build launched has no sidecar. A start that adopts it unchanged
/// records its launch facts, so the next start applies a sign-in plugin update in place
/// rather than replacing the server.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; real loader and loopback model"]
async fn real_opencode2_auth_plugins_update_in_place_on_a_server_launched_before_the_sidecar() {
    let folder = crate::tests::scratch::scratch("auth-swap-no-sidecar");
    let report = folder.join("report.jsonl");
    let a = auth(&folder, "a", false);
    let b = auth(&folder, "b", false);
    let versions = Versions::new("opencode2-plugin");
    let mut rig = rig("auth-swap-no-sidecar", a.clone(), &report, &versions, false).await;
    let binding = rig.binding("ses_auth_swap_no_sidecar");
    turn(&rig, &binding, "one").await;
    let pid = server_api(&rig, "GET", "/api/info", None)["pid"].clone();
    let sidecar = rig.root.join("holders/opencode2.launch-facts");
    // As an earlier build left it: launched, with no sidecar.
    std::fs::remove_file(&sidecar).unwrap();
    rig.restart_keeping_hosts(None).await.unwrap();
    assert_eq!(server_api(&rig, "GET", "/api/info", None)["pid"], pid);
    assert!(
        sidecar.exists(),
        "adopting the server unchanged records its launch facts"
    );
    rig.config.hosts.plugins = vec![b.clone()];
    rig.restart_keeping_hosts(None).await.unwrap();
    rig.running.host().wait_for_auth_plugin_trials().await;
    assert_eq!(
        server_api(&rig, "GET", "/api/info", None)["pid"],
        pid,
        "the sign-in update was applied in place"
    );
    test_servers(&report, "b", &pid);
    assert!(configured_plugin(&rig, &b));
    loaded(&rig, &b).await;
    turn(&rig, &binding, "two").await;
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; real loader and loopback model"]
async fn real_opencode2_auth_plugins_failed_load_keeps_config_and_names_health() {
    let folder = crate::tests::scratch::scratch("auth-fail-plugins");
    let report = folder.join("report.jsonl");
    let a = auth(&folder, "a", false);
    let bad = auth(&folder, "bad", true);
    let versions = Versions::new("opencode2-plugin");
    let mut rig = rig("auth-fail", a.clone(), &report, &versions, false).await;
    let binding = rig.binding("ses_auth_fail");
    turn(&rig, &binding, "one").await;
    let pid = server_api(&rig, "GET", "/api/info", None)["pid"].clone();
    let config_path = rig.root.join("opencode2-server/opencode.json");
    let sidecar_path = rig.root.join("holders/opencode2.launch-facts");
    let config = std::fs::read(&config_path).unwrap();
    let facts = std::fs::read(&sidecar_path).unwrap();
    rig.config.hosts.plugins = vec![bad.clone()];
    rig.restart_keeping_hosts(None).await.unwrap();
    rig.running.host().wait_for_auth_plugin_trials().await;
    assert_eq!(server_api(&rig, "GET", "/api/info", None)["pid"], pid);
    test_servers(&report, "bad", &pid);
    assert_eq!(std::fs::read(&config_path).unwrap(), config);
    assert_eq!(std::fs::read(&sidecar_path).unwrap(), facts);
    let reason = rig
        .running
        .host()
        .sign_in_health_reason()
        .expect("failed update must degrade health");
    assert!(reason.contains(bad.to_str().unwrap()), "{reason}");
    assert!(reason.contains("failed"), "{reason}");
    turn(&rig, &binding, "two").await;
    assert!(rows(&report)
        .iter()
        .rev()
        .find(|r| r["event"] == "prompt" && r["pid"] == pid)
        .is_some_and(|r| r["name"] == "a"));
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; real loader and loopback model"]
async fn real_opencode2_auth_plugins_interrupted_commit_rewrites_the_earlier_config() {
    let folder = crate::tests::scratch::scratch("auth-interrupted-plugins");
    let report = folder.join("report.jsonl");
    let a = auth(&folder, "a", false);
    let b = auth(&folder, "b", false);
    let versions = Versions::new("opencode2-plugin");
    let mut rig = rig("auth-interrupted", a.clone(), &report, &versions, false).await;
    let binding = rig.binding("ses_auth_interrupted");
    turn(&rig, &binding, "one").await;
    let pid = server_api(&rig, "GET", "/api/info", None)["pid"].clone();
    crate::opencode2::auth_plugins::interrupt_after_config_for_test(&rig.root);
    rig.config.hosts.plugins = vec![b.clone()];
    rig.restart_keeping_hosts(None).await.unwrap();
    rig.running.host().wait_for_auth_plugin_trials().await;
    assert!(
        configured_plugin(&rig, &b),
        "seam did not reach the config rename"
    );
    assert_eq!(server_api(&rig, "GET", "/api/info", None)["pid"], pid);
    let sidecar = rig.root.join("holders/opencode2.launch-facts");
    let pending: Value = serde_json::from_slice(&std::fs::read(&sidecar).unwrap()).unwrap();
    // Stop the interrupted module and start with A, whose digest still matches the
    // holder's original launch. That digest must not hide the installed B config.
    rig.config.hosts.plugins = vec![a.clone()];
    rig.restart_keeping_hosts(None).await.unwrap();
    rig.running.host().wait_for_auth_plugin_trials().await;
    test_servers(&report, "a", &pid);
    assert!(
        configured_plugin(&rig, &a),
        "kept B after an interrupted config update"
    );
    assert_eq!(server_api(&rig, "GET", "/api/info", None)["pid"], pid);
    assert_eq!(pending["state"], "pending");
    let applied: Value = serde_json::from_slice(&std::fs::read(sidecar).unwrap()).unwrap();
    assert_eq!(applied["state"], "applied");
    assert_eq!(applied["facts"]["auth_plugins"][0]["path"], json!(a));
    loaded(&rig, &a).await;
    turn(&rig, &binding, "two").await;
    assert!(rows(&report)
        .iter()
        .rev()
        .find(|r| r["event"] == "prompt" && r["pid"] == pid)
        .is_some_and(|r| r["name"] == "a"));
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_start_removes_only_proven_gone_sign_in_check_roots() {
    let mut rig = Rig::start("real-opencode2-auth-abandoned").await;
    let binding = rig.binding("ses_auth_abandoned");
    let first = rig
        .turn(
            &binding,
            json!({"prompt":"First.", "send_id":"first", "model":model()}),
        )
        .await;
    assert_eq!(first["state"], "completed");
    let live = held_record(&rig);
    let mut gone = live.clone();
    // A re-used pid with a different start time proves the recorded process is gone.
    gone.holder.identity.start.push_str("-previous");
    gone.keeper
        .as_mut()
        .unwrap()
        .identity
        .start
        .push_str("-previous");
    gone.host
        .as_mut()
        .unwrap()
        .identity
        .start
        .push_str("-previous");
    use thalamus_holder::record::{absence, record_path, write_record, Absence};
    assert_eq!(absence(&gone), Absence::Gone);
    assert!(matches!(absence(&live), Absence::NotProven(_)));
    let dead_root = rig.root.join(format!(
        "auth-plugin-check-{}",
        crate::opencode2::message_id()
    ));
    let live_root = rig.root.join(format!(
        "auth-plugin-check-{}",
        crate::opencode2::message_id()
    ));
    for (root, record) in [(&dead_root, &gone), (&live_root, &live)] {
        let holders = thalamus_holder::holders_dir(root);
        thalamus_holder::record::private_dir(&holders).unwrap();
        write_record(&record_path(&holders, "opencode2"), record).unwrap();
    }
    let pid = rig.running.server_pid().await;
    rig.restart_keeping_hosts(None).await.unwrap();
    let dead_remains = dead_root.exists();
    let live_remains = live_root.exists();
    assert_eq!(rig.running.server_pid().await, pid);
    assert!(rig.root.join("opencode2-server/opencode.json").exists());
    rig.running.shutdown().await;
    assert!(
        !dead_remains,
        "the startup scan left a proven-gone sign-in check behind"
    );
    assert!(
        live_remains,
        "the startup scan removed a root with recorded live processes"
    );
}
