use super::*;
use crate::holder_launch::compat::{Compat, Digests, Verdict};

#[cfg(unix)]
mod background;

fn facts(plugin: &str) -> Value {
    json!({"executable":"binary", "env":{}, "providers":{}, "arguments":[],
        "disabled_builtins":[], "native_tools":false, "own_compaction":true,
        "vault_accessor":false, "auth":{}, "logins":[],
        "auth_plugins":[{"path":plugin,"content":plugin}]})
}

fn record(facts: &Value) -> HolderRecord {
    #[cfg(unix)]
    let owner = 0;
    #[cfg(windows)]
    let owner = "S-1-5-21-1-2-3-1000";
    serde_json::from_value(json!({
        "version":1, "host_id":"opencode2", "holder":{
            "identity":{"pid":4242,"start":"boot:1","group":4242,"uid":owner},
            "exe_digest":"holder", "protocol":thalamus_holder::protocol::HOLDER_PROTOCOL},
        "control_endpoint":"127.0.0.1:1", "pin":"/pin",
        "launch_digest":crate::holder_launch::digest::launch_digest(facts),
        "digest_algorithm":crate::holder_launch::digest::ALGORITHM,
        "plugin":{"digest":"loader"}
    }))
    .unwrap()
}

fn compat(root: &Path, facts: &Value) -> Compat {
    let mut compat = Compat::this_build();
    let mut expected: crate::holder_launch::compat::Expectation = Digests {
        algorithm: crate::holder_launch::digest::ALGORITHM.into(),
        launch: crate::holder_launch::digest::launch_digest(facts),
        plugin: "loader".into(),
    }
    .into();
    expected.replace_changed_launch = true;
    compat.digests.insert(held::HOST_ID.into(), expected);
    compat.opencode2_launch = Some((root.to_owned(), facts.clone()));
    compat
}

fn write(root: &Path, record: &HolderRecord, facts: &Value) {
    thalamus_holder::record::private_dir(&thalamus_holder::holders_dir(root)).unwrap();
    let sidecar = json!({"holder": record.holder.identity, "facts": facts,
        "digest": crate::holder_launch::digest::launch_digest(facts), "state": "applied"});
    write_private_atomically(
        &path(root, held::HOST_ID),
        &serde_json::to_vec(&sidecar).unwrap(),
    )
    .unwrap();
}

#[tokio::test(start_paused = true)]
async fn an_unreadable_opencode_sign_in_record_delays_the_drain_comparison() {
    use crate::holder_launch::compat::READ_AGAIN_FOR;
    let root = tempfile::tempdir().unwrap();
    let mut before = facts("/plugins/original-auth");
    let current = facts("/plugins/current-auth");
    // The fallback launch digest alone would require a drain.
    before["native_tools"] = json!(true);
    let record = record(&before);
    let compat = compat(root.path(), &current);
    let sidecar = path(root.path(), held::HOST_ID);
    std::fs::create_dir_all(&sidecar).unwrap();
    let check = || compat.check(&record).unwrap_err();
    assert!(check().contains("sign-in record can't be read"));
    assert!(compat.compare(&record, None).is_err());
    tokio::time::advance(READ_AGAIN_FOR / 2).await;
    std::fs::remove_dir(&sidecar).unwrap();
    write(root.path(), &record, &current);
    assert_eq!(compat.verdict(&record), Verdict::Adopt);

    std::fs::remove_file(&sidecar).unwrap();
    std::fs::create_dir(&sidecar).unwrap();
    assert!(check().contains("sign-in record can't be read"));
    tokio::time::advance(READ_AGAIN_FOR).await;
    assert!(
        matches!(compat.verdict(&record), Verdict::Drain(reason) if reason.contains("launch digest"))
    );
}

#[test]
fn auth_plugins_only_paths_or_contents_can_change_in_place() {
    let a = facts("/plugins/anthropic-auth-1.2.3");
    let b = facts("/plugins/anthropic-auth-npm-1.2.4/index.mjs");
    assert!(auth_only(&a, &b));
    let mut content = a.clone();
    content["auth_plugins"][0]["content"] = json!("changed");
    assert!(auth_only(&a, &content));
    assert!(!auth_only(&a, &a));
    for key in a
        .as_object()
        .unwrap()
        .keys()
        .filter(|k| *k != "auth_plugins")
    {
        let mut changed = b.clone();
        changed[key] = json!("different");
        assert!(!auth_only(&a, &changed), "accepted changed {key}");
    }
    for plugins in [json!([]), json!([{}, {}]), Value::Null] {
        let mut changed = b.clone();
        changed["auth_plugins"] = plugins;
        assert!(!auth_only(&a, &changed));
    }
}

#[test]
fn a_same_count_plugin_family_change_requires_replacement() {
    let a = facts("/plugins/anthropic-auth-1.2.3");
    let b = facts("/plugins/openai-auth-npm-1.2.4/index.mjs");
    assert!(!auth_only(&a, &b));
}

#[cfg(unix)]
const RELAY_FAMILIES_PROBE: &str = r#"
import { writeFileSync } from 'node:fs';
export default { id: 'check-relay-families', async setup() {
  const get = globalThis[Symbol.for('cortexkit.vault')];
  const outcomes = {};
  for (const family of ['anthropic-auth', 'openai-auth', 'claustrum-auth', 'antigravity-auth']) {
    const client = get(family);
    try {
      outcomes[family] = (await client.listScoped()).rows.map(row => row.id);
    } catch (error) {
      outcomes[family] = error.code ?? String(error);
    } finally {
      client.close();
    }
  }
  writeFileSync(process.env.RELAY_FAMILY_REPORT, JSON.stringify(outcomes));
}};
"#;

#[cfg(unix)]
async fn check_relay_families(sign_in_update: bool) {
    use crate::vault_relay::real_tests;
    let root = crate::tests::scratch::scratch("rfm");
    let report = root.join("families.json");
    let mut hosts = crate::opencode2::Hosts {
        env: [("RELAY_FAMILY_REPORT".into(), report.display().to_string())].into(),
        ..Default::default()
    };
    if !sign_in_update {
        let openai = root.join("openai-auth-npm-1.2.3");
        std::fs::create_dir(&openai).unwrap();
        std::fs::write(
            openai.join("package.json"),
            r#"{"name":"openai-auth","type":"module","main":"./index.mjs"}"#,
        )
        .unwrap();
        std::fs::write(
            openai.join("index.mjs"),
            "export default { id: 'openai-auth' };",
        )
        .unwrap();
        hosts.plugins.push(openai);
    }
    let (host, _relay, _vault) = real_tests::relayed_host(&root, RELAY_FAMILIES_PROBE, hosts).await;
    if sign_in_update {
        host.check_auth_plugins()
            .await
            .expect("the sign-in update check failed");
    } else {
        host.start_server()
            .await
            .expect("the OpenCode server failed to start");
    }
    let seen = real_tests::report(&report, 20).await;
    host.shutdown().await;
    assert_eq!(seen["anthropic-auth"], json!(["oauth:anthropic"]));
    assert_eq!(
        seen["openai-auth"],
        if sign_in_update {
            json!("plugin_not_allowed")
        } else {
            json!(["chatgpt:openai"])
        }
    );
    assert_eq!(seen["claustrum-auth"], "plugin_not_allowed");
    assert_eq!(seen["antigravity-auth"], "plugin_not_allowed");
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN"]
async fn real_opencode2_relay_grant_matches_the_servers_configured_plugins() {
    check_relay_families(false).await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN"]
async fn real_opencode2_sign_in_update_gets_a_grant_for_only_the_plugins_it_checks() {
    check_relay_families(true).await;
}

#[test]
fn auth_plugins_missing_stale_or_corrupt_facts_keep_the_old_digest_rule() {
    let root = tempfile::tempdir().unwrap();
    let a = facts("a");
    let b = facts("b");
    let record = record(&a);
    assert_eq!(compat(root.path(), &a).verdict(&record), Verdict::Adopt);
    assert!(matches!(
        compat(root.path(), &b).verdict(&record),
        Verdict::Drain(_)
    ));
    let mut stale = record.clone();
    stale.holder.identity.start = "reused-pid".into();
    write(root.path(), &stale, &a);
    assert!(read(root.path(), &record).unwrap().is_none());
    assert!(matches!(
        compat(root.path(), &b).verdict(&record),
        Verdict::Drain(_)
    ));
    write(root.path(), &record, &a);
    let mut corrupt: Value =
        serde_json::from_slice(&std::fs::read(path(root.path(), held::HOST_ID)).unwrap()).unwrap();
    corrupt["digest"] = json!("bad");
    std::fs::write(
        path(root.path(), held::HOST_ID),
        serde_json::to_vec(&corrupt).unwrap(),
    )
    .unwrap();
    assert!(read(root.path(), &record).unwrap().is_none());
}

#[test]
fn auth_plugins_sidecar_is_authoritative_in_both_update_directions() {
    let root = tempfile::tempdir().unwrap();
    let a = facts("a");
    let b = facts("b");
    let record = record(&a);
    write(root.path(), &record, &a);
    assert_eq!(compat(root.path(), &b).verdict(&record), Verdict::Adopt);
    write(root.path(), &record, &b);
    assert_eq!(compat(root.path(), &b).verdict(&record), Verdict::Adopt);
    assert!(read(root.path(), &record)
        .unwrap()
        .unwrap()
        .needs_update(&a));
    assert_eq!(compat(root.path(), &a).verdict(&record), Verdict::Adopt);
    for key in a
        .as_object()
        .unwrap()
        .keys()
        .filter(|k| *k != "auth_plugins")
    {
        let mut changed = a.clone();
        changed[key] = json!("different");
        assert!(
            matches!(
                compat(root.path(), &changed).verdict(&record),
                Verdict::Drain(_)
            ),
            "accepted changed {key}"
        );
    }
    let mut loader = compat(root.path(), &b);
    loader.digests.get_mut(held::HOST_ID).unwrap().plugin = Ok("new-loader".into());
    assert!(matches!(loader.verdict(&record), Verdict::Replace(_)));
}

#[test]
fn auth_plugins_retires_plaintext_sidecar_without_changing_holder_placement() {
    let root = tempfile::tempdir().unwrap();
    let mut a = facts("a");
    a["env"] = json!({"ARBITRARY": "private-env-value"});
    a["providers"] = json!({"provider":{"test":{"options":{"apiKey":"private-provider-value"}}}});
    a["auth"] = json!({"test": "private-auth-value"});
    let record = record(&a);
    write(root.path(), &record, &a);
    assert_eq!(compat(root.path(), &a).verdict(&record), Verdict::Adopt);
    let file = std::fs::read_to_string(path(root.path(), held::HOST_ID)).unwrap();
    assert!(
        !file.contains("private-"),
        "legacy facts must not retain values"
    );
    assert_eq!(compat(root.path(), &a).verdict(&record), Verdict::Adopt);
    let mut changed = a;
    changed["env"]["ARBITRARY"] = json!("another-value");
    assert!(matches!(
        compat(root.path(), &changed).verdict(&record),
        Verdict::Drain(_)
    ));
}

#[test]
fn auth_plugins_sidecar_leaves_holder_records_and_legacy_decisions_unchanged() {
    let root = tempfile::tempdir().unwrap();
    let a = facts("a");
    let b = facts("b");
    let record = record(&a);
    let before = serde_json::to_vec(&record).unwrap();
    write(root.path(), &record, &b);
    assert!(
        crate::staging::check(
            &thalamus_holder::holders_dir(root.path()),
            &Compat::this_build()
        )
        .is_ok(),
        "a holder scan mistook the sidecar for a record"
    );
    let decoded: HolderRecord = serde_json::from_slice(&before).unwrap();
    assert_eq!(decoded, record);
    assert_eq!(serde_json::to_vec(&decoded).unwrap(), before);
    // Without sidecar support, the unchanged holder digest still decides adoption.
    let mut legacy = compat(root.path(), &b);
    legacy.opencode2_launch = None;
    assert!(matches!(legacy.verdict(&decoded), Verdict::Drain(_)));
    assert_eq!(compat(root.path(), &b).verdict(&decoded), Verdict::Adopt);
}

#[test]
fn auth_plugins_pending_facts_force_a_check_even_when_the_target_digest_matches() {
    let root = tempfile::tempdir().unwrap();
    let a = facts("a");
    let b = facts("b");
    let record = record(&a);
    write(root.path(), &record, &b);
    let mut pending = read(root.path(), &record).unwrap().unwrap();
    pending.state = State::Pending;
    write_private_atomically(
        &path(root.path(), held::HOST_ID),
        &serde_json::to_vec(&pending).unwrap(),
    )
    .unwrap();
    let pending = read(root.path(), &record).unwrap().unwrap();
    assert!(pending.needs_update(&a));
    assert!(pending.needs_update(&b));
    assert_eq!(compat(root.path(), &a).verdict(&record), Verdict::Adopt);
    assert_eq!(compat(root.path(), &b).verdict(&record), Verdict::Adopt);
    let mut other = b.clone();
    other["env"] = json!({"OTHER":"new"});
    assert!(!pending.needs_update(&other));
    assert!(matches!(
        compat(root.path(), &other).verdict(&record),
        Verdict::Drain(_)
    ));
}
