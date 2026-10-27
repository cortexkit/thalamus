use super::*;
use crate::bridge::shim_v4::WindowIngest;
use std::io::{BufRead, Read, Write};
use std::process::Stdio;

async fn exercise(order: &str) {
    let f = fixture();
    for n in 0..3 {
        f.call(
            &owner(),
            "session.send",
            send(&format!("prompt {n}"), &format!("send-{n}")),
        )
        .await
        .unwrap();
        f.host.answer(&f.host.only(), &format!("answer {n}"), None);
        f.observe(&owner().session_ref().unwrap()).await;
    }
    let key = owner().session_ref().unwrap();
    f.runner.open(&key).await.unwrap();
    let before = f.runner.head(&owner(), &json!({})).await.unwrap();
    let before_read: Value =
        serde_json::from_str(&f.runner.read(&owner(), &json!({})).await.unwrap()).unwrap();
    let history: Value = serde_json::from_str(
        &f.runner
            .history(&owner(), &json!({"limit":1}))
            .await
            .unwrap(),
    )
    .unwrap();
    let cursor = history["older"].as_str().unwrap().to_owned();
    let raw = f.host.session(|s| {
        s.rows
            .iter()
            .map(|raw| serde_json::from_str::<Value>(raw).unwrap())
            .collect::<Vec<_>>()
    });
    let bridge = crate::bridge::Bridge::with_shim_store_for_tests(
        Arc::new(crate::health::Health::default()),
        f.store.clone(),
    )
    .unwrap();
    bridge.set_runner(&f.runner);
    let launch = bridge.launch().unwrap();
    launch.set_runner_managed(true);
    launch.set_runner_session(Some(&key));
    let mut child = std::process::Command::new("node")
        .current_dir(std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../.."))
        .args(["--input-type=module", "-e", r#"
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { createShim } from './opencode-plugin/thalamus/shim/index.mjs';
import { connect } from './opencode-plugin/thalamus/shim/transport.mjs';
import { BRIDGE_PROTOCOLS, CAPABILITIES, PLUGIN_VERSION } from './opencode-plugin/thalamus/transport.mjs';
const [origin, token, sessionID, raw, order] = process.argv.slice(1);
const settings = { origin, token };
const deferred = () => { let resolve; const promise = new Promise(done => { resolve = done; }); return { promise, resolve }; };
const bootstrap = deferred(), synced = deferred(), native = deferred(), release = deferred();
const input = () => new Promise(resolve => process.stdin.once('data', resolve));
let nativeBatches = 0;
const resyncs = [];
setTimeout(() => { console.error('removal synchronization did not finish', JSON.stringify(resyncs)); process.exit(1); },10000).unref();
const admission = await fetch(origin + '/bridge/v2/admit', {
  method:'POST',headers:{Authorization:`Bearer ${token}`,'Content-Type':'application/json'},
  body:JSON.stringify({protocol_version:2,request_id:randomUUID(),session_id:sessionID,
    plugin_version:PLUGIN_VERSION,bridge_protocols:BRIDGE_PROTOCOLS,opencode_version:'1.18.35',capabilities:CAPABILITIES}),
});
assert.equal((await admission.json()).decision,'allow');
const realFetch = globalThis.fetch;
globalThis.fetch = async (...args) => {
  const path = new URL(args[0]).pathname;
  const request = path.endsWith('/batch') ? JSON.parse(args[1].body) : null;
  if (request?.resync) {
    resyncs.push(request.resync);
    if (request.resync.native && ++nativeBatches === 1) {
      native.resolve();
      if (order === 'transform_first') await release.promise;
    }
  }
  return realFetch(...args);
};
const shim = createShim({connect:(options,id,callbacks) => {
  const connection = connect(options,id,{...callbacks,acknowledge:reply => { callbacks.acknowledge(reply); bootstrap.resolve(); }});
  return {...connection,synchronize:async () => { const state = await connection.synchronize(); synced.resolve(); return state; }};
}});
try {
  await shim.step(settings,sessionID,JSON.parse(raw));
  await bootstrap.promise;
  const removed = input();
  console.log('READY');
  await removed;
  const surviving = () => JSON.parse(raw).slice(0,2);
  if (order === 'fallback') {
    await shim.step(settings,sessionID,surviving());
  } else {
    const result = shim.event({type:'message.removed',properties:{sessionID,messageID:JSON.parse(raw)[2].info.id}},sessionID);
    assert.equal(result,undefined,'a native removal event must return without waiting for repair');
    if (order === 'transform_first') {
      await native.promise;
      const step = shim.step(settings,sessionID,surviving());
      release.resolve();
      await step;
    }
    await synced.promise;
  }
  const checked = input();
  console.log('SYNCED');
  await checked;
  await shim.step(settings,sessionID,surviving());
  console.log(JSON.stringify({nativeBatches,resyncs}));
} finally { shim.forget(sessionID); process.stdin.destroy(); }
"#, &bridge.url, &launch.token, &f.host.only(), &serde_json::to_string(&raw).unwrap(), order])
        .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap();
    let mut stdout = std::io::BufReader::new(child.stdout.take().unwrap());
    let mut ready = String::new();
    stdout.read_line(&mut ready).unwrap();
    assert_eq!(ready.trim(), "READY");
    let host = f.host.only();
    {
        let mut hosts = f.host.sessions.lock().unwrap();
        let host = hosts.get_mut(&host).unwrap();
        host.rows.truncate(2);
        let mut row: Value = serde_json::from_str(&host.rows[0]).unwrap();
        row["info"]["summary"] = json!({"diffs":[]});
        host.rows[0] = row.to_string();
    }
    child
        .stdin
        .as_mut()
        .unwrap()
        .write_all(b"REMOVED\n")
        .unwrap();
    let mut synchronized = String::new();
    stdout.read_line(&mut synchronized).unwrap();
    let at_sync = f.runner.head(&owner(), &json!({})).await.unwrap();
    let at_sync_read: Value =
        serde_json::from_str(&f.runner.read(&owner(), &json!({})).await.unwrap()).unwrap();
    let past = f.runner.history(&owner(), &json!({"cursor":cursor})).await;
    if synchronized.trim() == "SYNCED" {
        child
            .stdin
            .as_mut()
            .unwrap()
            .write_all(b"CHECKED\n")
            .unwrap();
    }
    drop(child.stdin.take());
    let mut trace = String::new();
    stdout.read_to_string(&mut trace).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "order={order}: {ready}{synchronized}{trace}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(synchronized.trim(), "SYNCED");
    assert_eq!(
        at_sync["history_version"].as_u64().unwrap(),
        before["history_version"].as_u64().unwrap() + 1,
        "order={order}: {trace}"
    );
    assert_eq!(past.unwrap_err().code, "cursor_expired", "order={order}");
    assert_eq!(
        at_sync_read["messages"][0]["message"], before_read["messages"][0]["message"],
        "surviving metadata changed: {order}"
    );
    let session = f.runner.session(&key).unwrap().unwrap();
    let descent = serde_json::to_value(session.descends_from).unwrap();
    assert_eq!(descent["lineage_id"], before["lineage_id"], "order={order}");
    assert_eq!(descent["through_ordinal"], 1, "order={order}");
    let after = f.runner.head(&owner(), &json!({})).await.unwrap();
    assert_eq!(
        after["history_version"], at_sync["history_version"],
        "the next transform repeated the removal: {order}: {trace}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_removal_repairs_reads_without_a_prompt_and_serializes_with_a_transform() {
    for order in ["repair_first", "transform_first"] {
        exercise(order).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_next_transform_still_repairs_a_missed_native_removal() {
    exercise("fallback").await;
}
