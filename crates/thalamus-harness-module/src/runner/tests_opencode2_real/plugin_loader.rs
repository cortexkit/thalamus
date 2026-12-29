use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the pinned OpenCode 2 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_deployment_turn_with_placed_and_bundled_plugins() {
    use crate::config::{Deployment, LaunchConfig};

    for (label, override_plugin) in [("oc2-placed", true), ("oc2-bundled", false)] {
        let rig = Rig::start_configured_host(
            label,
            None,
            Default::default(),
            false,
            None,
            (None, None),
            |root, config| {
                let mut file = json!({"format": 2, "opencode2": {"executable": config.executable}});
                if override_plugin {
                    file["opencode2"]["plugin"] = json!(config.plugin);
                }
                let deployment = Deployment::parse(file.to_string().as_bytes()).unwrap();
                let resolved = LaunchConfig::resolve(root, deployment, Default::default());
                config.plugin = resolved.opencode2.unwrap().plugin;
            },
        )
        .await;
        let binding = rig.binding("ses_deployment_plugin");
        let status = rig
            .turn(
                &binding,
                json!({"prompt":"Say hello", "send_id":"one", "model":model()}),
            )
            .await;
        assert_eq!(status["state"], "completed", "{label}: {status}");
        rig.running.shutdown().await;
    }
}

const LOADER: &str = r#"
import {readFileSync, closeSync, appendFileSync} from 'node:fs';
const windowsReaderEntry = './windows-token.ts';
const readWindowsToken = process.platform === 'win32'
  ? (await import(windowsReaderEntry)).readWindowsToken : undefined;
const key = Symbol.for('thalamus.test.loader-link');
const link = globalThis[key] ??= (() => {
  const fd = Number(process.env.THALAMUS_BRIDGE_TOKEN_FD);
  if (readWindowsToken) return {url:process.env.THALAMUS_BRIDGE_URL, token:readWindowsToken(fd)};
  try { return {url:process.env.THALAMUS_BRIDGE_URL, token:readFileSync(fd, 'utf8').trim()}; }
  finally { closeSync(fd); }
})();
export default {id:'thalamus', async setup(ctx) {
  async function call(route, value) {
    const response = await fetch(link.url + route, {method:'POST', headers:{
      'content-type':'application/json', authorization:'Bearer ' + link.token,
      'x-thalamus-loader':'stand-in-loader', 'x-thalamus-plugin':'stand-in-version',
      'x-thalamus-plugin-failed':'stand-in-bad-version'}, body:JSON.stringify(value)});
    if (!response.ok) throw new Error(route + ':' + response.status);
    const reply = await response.json();
    appendFileSync(process.env.THALAMUS_LOADER_TEST_REPORT, JSON.stringify({route, location:ctx.location.directory, reply}) + '\n');
    return reply;
  }
  await call('/oc2/registrations', {location:ctx.location.directory});
  await ctx.session.hook('prompt', event => call('/oc2/surface', {session_id:event.sessionID}));
  await ctx.session.hook('title', () => {throw new Error('no-test-title');});
}};
"#;

async fn rig(label: &str) -> (Rig, std::path::PathBuf, std::path::PathBuf) {
    rig_with_vault(label, None).await
}

/// `vault`: as [`Rig::start_full_loader`]'s, whether the server reaches the vault through
/// the module's relay and loads the vault accessor plugin.
async fn rig_with_vault(
    label: &str,
    vault: Option<bool>,
) -> (Rig, std::path::PathBuf, std::path::PathBuf) {
    let folder = crate::tests::scratch::scratch(&format!("{label}-loader"));
    let loader = folder.join("loader");
    std::fs::create_dir_all(&loader).unwrap();
    std::fs::write(
        loader.join("package.json"),
        r#"{"name":"thalamus-loader-test","type":"module","main":"./index.mjs"}"#,
    )
    .unwrap();
    std::fs::write(loader.join("index.mjs"), LOADER).unwrap();
    // Reuse the real loader's Windows reader rather than hand a raw HANDLE to node:fs.
    #[cfg(windows)]
    std::fs::write(
        loader.join("windows-token.ts"),
        include_str!("../../../../../opencode2-plugin/thalamus/loader/index.ts"),
    )
    .unwrap();
    let report = folder.join("report.jsonl");
    let hosts = crate::opencode2::Hosts {
        env: [(
            "THALAMUS_LOADER_TEST_REPORT".into(),
            report.display().to_string(),
        )]
        .into(),
        ..Default::default()
    };
    let rig = Rig::start_full_loader(label, None, hosts, false, vault, Some(loader.clone())).await;
    (rig, loader, report)
}

/// The module's servers run with the vault relay on. The vault accessor plugin is part of
/// the plugin version, not of the loader, so a server behind a loader still loads it from
/// the version's folder: the loader folder holds none, and naming it there kept the server
/// from starting at all.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_plugin_loader_starts_with_the_vault_relay_on() {
    // A short label: the vault relay's socket path lives under it.
    let (rig, loader, _report) = rig_with_vault("plv", Some(true)).await;
    assert!(!loader
        .join(crate::opencode2::VAULT_ACCESSOR_PLUGIN)
        .exists());
    let binding = rig.binding("ses_loader_vault");
    let first = rig
        .turn(
            &binding,
            json!({"prompt":"Say hello", "send_id":"one", "model":model()}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_plugin_loader_keeps_the_host_and_names_the_new_version() {
    let (mut rig, _loader, report) = rig("real-plugin-loader-keep").await;
    let binding = rig.binding("ses_loader");
    let first = rig
        .turn(
            &binding,
            json!({"prompt":"Say hello", "send_id":"one", "model":model()}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");
    let pid = server_api(&rig, "GET", "/api/info", None)["pid"].clone();
    assert!(pid.as_u64().unwrap() > 0);
    let old = crate::holder_launch::digest::content_digest(&rig.config.plugin).unwrap();
    let version = rig.root.join("new-version");
    std::fs::create_dir(&version).unwrap();
    std::fs::write(version.join("index.ts"), "export default {};").unwrap();
    rig.config.plugin = version.clone();
    rig.restart_keeping_hosts(None).await.unwrap();
    assert_eq!(server_api(&rig, "GET", "/api/info", None)["pid"], pid);
    let next = rig
        .turn(
            &binding,
            json!({"prompt":"Say hello again", "send_id":"two"}),
        )
        .await;
    assert_eq!(next["state"], "completed", "{next}");
    let rows: Vec<Value> = std::fs::read_to_string(report)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let versions: Vec<&str> = rows
        .iter()
        .filter_map(|r| r["reply"]["plugin"]["version"].as_str())
        .collect();
    assert!(versions.contains(&old.as_str()), "{rows:?}");
    let wanted = crate::holder_launch::digest::content_digest(&version).unwrap();
    assert_eq!(versions.last(), Some(&wanted.as_str()));
    let reports = rig.running.host().loader_report_for_test(false);
    assert!(reports.as_array().unwrap().iter().any(
        |r| r["loader"] == "stand-in-loader" && r["failed"] == json!(["stand-in-bad-version"])
    ));
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_plugin_loader_failed_location_is_not_delivered_as_host_unavailable() {
    let (rig, loader, _report) = rig("real-plugin-loader-refuse").await;
    let binding = rig.binding("ses_loader_refuse");
    let first = rig
        .turn(
            &binding,
            json!({"prompt":"Before the failure", "send_id":"before", "model":model()}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");
    rig._watcher.abort();
    let native = native_of(&rig, &binding);
    let before = server_message_ids(&rig, &native);
    std::fs::write(
        loader.join("index.mjs"),
        format!("{LOADER}\nthrow new Error('LOADER_EVALUATION_FAILED');\n"),
    )
    .unwrap();
    let location = rig
        .runner
        .session(&binding.session_ref().unwrap())
        .unwrap()
        .unwrap()
        .project_root;
    let path = format!("/api/plugin?location%5Bdirectory%5D={location}");
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let listing = server_api(&rig, "GET", &path, None);
        if listing["data"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p["source"]["path"] == json!(loader) && p["state"]["status"] == "failed")
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "no failed loader entry: {listing}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    rig.running.host().loader_report_for_test(true);
    let pending = rig
        .call(
            &binding,
            "session.send",
            json!({"prompt":"NEVER_REACHED_LOADER", "send_id":"blocked"}),
        )
        .await;
    assert_eq!(pending["state"], "pending", "{pending}");
    let reference = binding.session_ref().unwrap();
    let id = json!(["prefrontal-core", "blocked"]).to_string();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
    let mut aged = false;
    let answer = loop {
        rig.runner.observe(&reference).await;
        let answer = rig
            .call(
                &binding,
                "session.send_status",
                json!({"send_id":"blocked"}),
            )
            .await;
        if answer["state"] != "pending" {
            break answer;
        }
        // A folder whose loader failed is a host that isn't ready: the send waits as it
        // would for an unavailable host. Age that wait past its five minutes rather than
        // waiting them out; the server and loader stay real.
        let waiting = rig
            .runner
            .store
            .read(&reference, |tx| tx.send::<super::super::SendRecord>(&id))
            .unwrap()
            .is_some_and(|send| send.host_wait.is_some());
        if waiting && !aged {
            rig.runner.age_host_wait_for_test(&reference, &id, 300_001);
            aged = true;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "handover did not settle: {answer}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    };
    assert_eq!(answer["state"], "not_delivered", "{answer}");
    assert_eq!(answer["reason"], "host_unavailable", "{answer}");
    assert_eq!(server_message_ids(&rig, &native), before);
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_plugin_loader_refuses_a_fork_question_without_an_active_loader() {
    use crate::runner::fork::{Flight, ForkHost, ForkRecord};
    let (rig, loader, _) = rig("real-plugin-loader-fork-refuse").await;
    let binding = rig.binding("ses_loader_fork");
    let first = rig
        .turn(
            &binding,
            json!({"prompt":"Before the fork", "send_id":"head", "model":model()}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");
    let reference = binding.session_ref().unwrap();
    let record = rig.runner.session(&reference).unwrap().unwrap();
    let host = rig.running.host();
    let child = "ses_fork_loader_guard";
    host.create_fork_child(
        &record.project_root,
        child,
        json!({"providerID":"probe", "id":"probe"}),
    )
    .await
    .unwrap();
    // A prepared child and an in-flight question suffice to exercise native handover;
    // no request-base reconstruction should be reached with a failed loader.
    let fork: ForkRecord =
        serde_json::from_value(json!({"fork_id":"loader-guard", "session_ref":reference,
        "principal":"prefrontal-core", "head":native_of(&rig, &binding), "child":child,
        "prepared_at_ms":crate::now().0, "active_at_ms":crate::now().0}))
        .unwrap();
    let flight = Arc::new(Flight::new(
        fork.fork_id.clone(),
        "ask".into(),
        1,
        "run-loader-guard".into(),
        reference.clone(),
        child.into(),
        json!({"question":crate::opencode2::message_id()}),
        None,
        json!({"tools":[]}),
    ));
    let mut claim = host.forks().claim(&fork.fork_id).unwrap();
    claim.fly(flight.clone());
    std::fs::write(
        loader.join("index.mjs"),
        format!("{LOADER}\nthrow new Error('LOADER_FORK_FAILURE');\n"),
    )
    .unwrap();
    let path = format!(
        "/api/plugin?location%5Bdirectory%5D={}",
        record.project_root
    );
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let listing = server_api(&rig, "GET", &path, None);
        if listing["data"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p["source"]["path"] == json!(loader) && p["state"]["status"] == "failed")
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "no failed loader entry: {listing}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    host.loader_report_for_test(true);
    let before = server_message_ids(&rig, child);
    let result = ForkHost::turn(
        host.as_ref(),
        &rig.runner,
        &fork,
        &flight,
        "NEVER_REACHED_FORK",
    )
    .await;
    let Err(refusal) = result else {
        panic!("the fork question reached a location without its loader");
    };
    assert_eq!(refusal.code, super::super::errors::TRANSIENT);
    assert_eq!(server_message_ids(&rig, child), before);
    drop(claim);
    rig.running.shutdown().await;
}
