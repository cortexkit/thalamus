//! Exercise the shipped JavaScript shim against the module's HTTP bridge and runner.
//! The host is in memory; neither side of the plugin/module exchange is substituted.
use super::*;

#[tokio::test]
async fn dropping_the_runner_releases_its_manager_with_the_bridge_installed() {
    let dir = tempfile::tempdir().unwrap();
    let (store, ledger) = crate::tests::open(&dir.path().join("store.db"));
    let mut manager = Arc::new(
        crate::opencode::Manager::new_with_store(
            crate::opencode::Config {
                allowed_roots: vec![dir.path().to_path_buf()],
                session_events: false,
                executable: "opencode".into(),
                plugin: std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("../../opencode-plugin/thalamus/index.mjs"),
                providers: json!({}),
                native_tools: Default::default(),
                mc_ui: Default::default(),
                hosts: Default::default(),
            },
            dir.path().to_path_buf(),
            ledger.clone(),
            Arc::new(crate::health::Health::default()),
            Some(store.clone()),
        )
        .unwrap(),
    );
    let runner = Runner::new(
        store.clone(),
        crate::high_water::test_handle(&store),
        ledger,
        manager.clone(),
        None,
    )
    .unwrap();
    manager.set_runner(&runner);
    let runner_lifetime = Arc::downgrade(&runner);
    manager.drain_runner_bridge().await;
    drop(runner);
    assert!(
        runner_lifetime.upgrade().is_none(),
        "bridge retained the runner"
    );
    assert!(matches!(
        crate::bridge::shim_v4::WindowIngest::open(&runner_lifetime, "ended").await,
        Err("shim_unavailable")
    ));
    assert!(
        Arc::get_mut(&mut manager).is_some(),
        "runner retained its manager"
    );
    let manager_lifetime = Arc::downgrade(&manager);
    drop(manager);
    assert!(manager_lifetime.upgrade().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_plugin_accepts_the_runner_window_open_and_watch_contract() {
    let f = fixture();
    f.call(&owner(), "session.send", send("hello", "plugin-contract"))
        .await
        .unwrap();
    let session_ref = owner().session_ref().unwrap();
    let bridge = crate::bridge::Bridge::with_shim_store_for_tests(
        Arc::new(crate::health::Health::default()),
        f.store.clone(),
    )
    .unwrap();
    // Use the same attachment as production, not a test-only WindowIngest adapter.
    bridge.set_runner(&f.runner);
    let launch = bridge.launch().unwrap();
    launch.set_runner_managed(true);
    launch.set_runner_session(Some(&session_ref));
    let native = f.host.only();
    let raw = f.host.session(|s| s.rows[0].clone());
    let output = std::process::Command::new("node")
        .current_dir(std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../.."))
        .args([
            "--input-type=module",
            "-e",
            r#"
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { createShim } from './opencode-plugin/thalamus/shim/index.mjs';
import { connect } from './opencode-plugin/thalamus/shim/transport.mjs';
import { numberParts, cleanModelText, exposeModelText } from './opencode-plugin/thalamus/shim/tags.mjs';
import { BRIDGE_PROTOCOLS, CAPABILITIES, PLUGIN_VERSION } from './opencode-plugin/thalamus/transport.mjs';
const [origin, token, sessionID, raw] = process.argv.slice(1);
const settings = { origin, token };
const admission = await fetch(origin + '/bridge/v2/admit', {
  method: 'POST', headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
  body: JSON.stringify({ protocol_version: 2, request_id: randomUUID(), session_id: sessionID,
    plugin_version: PLUGIN_VERSION, bridge_protocols: BRIDGE_PROTOCOLS, opencode_version: '1.18.35', capabilities: CAPABILITIES }),
});
assert.equal(admission.status, 200);
assert.equal((await admission.json()).decision, 'allow');
const exchanges = [];
setTimeout(() => {
  console.error('plugin/module exchange did not finish', JSON.stringify(exchanges));
  process.exit(1);
}, 10_000).unref();
const realFetch = globalThis.fetch;
let sawBatch, sawWatch;
const batch = new Promise(resolve => { sawBatch = resolve; });
const watch = new Promise(resolve => { sawWatch = resolve; });
globalThis.fetch = async (...args) => {
  const response = await realFetch(...args);
  const reply = await response.clone().json();
  const path = new URL(args[0]).pathname;
  exchanges.push({ path, status: response.status, reply });
  if (path.endsWith('/batch')) sawBatch(reply);
  if (path.endsWith('/watch')) sawWatch(reply);
  return response;
};
const shim = createShim({ connect, numberParts, cleanModelText, exposeModelText });
try {
  const messages = [JSON.parse(raw)];
  await shim.step(settings, sessionID, messages);
  assert.equal((await batch).accepted, true);
  const control = await watch;
  assert.ok(Number.isSafeInteger(control.seq));
  await shim.settled(sessionID);
  // A watched control must remain usable by the next model step too.
  await shim.step(settings, sessionID, [JSON.parse(raw)]);
  const opened = exchanges.find(e => e.path.endsWith('/open'));
  assert.equal(opened.status, 200);
  assert.equal(opened.reply.limits.max_output_tokens, null);
  assert.equal(opened.reply.limits.final_step, false);
  assert.deepEqual(messages, [JSON.parse(raw)]);
  console.log(JSON.stringify(exchanges));
} catch (error) {
  console.error(JSON.stringify(exchanges));
  throw error;
} finally {
  shim.forget(sessionID);
}
"#,
            &bridge.url,
            &launch.token,
            &native,
            &raw,
        ])
        .output()
        .expect("Node 22 or newer is required by the bridge tests");
    assert!(
        output.status.success(),
        "real plugin/module exchange failed:\n{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let exchanges: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(exchanges.as_array().unwrap().len() >= 3, "{exchanges}");
}
