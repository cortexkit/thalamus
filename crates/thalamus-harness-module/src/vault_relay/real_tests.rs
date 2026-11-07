//! The relay with real hosts: an auth plugin inside a real OpenCode 2.2.3 server (and, in
//! `pi_hosted/tests/real.rs`, inside a real Pi 1.5.0 head) takes its client from the vault
//! accessor the host's Thalamus plugin installs, lists and reads its share through the
//! relay, gets the vault's receipt field for field, and is refused a credential outside
//! its share. The relay is switched on through the module's own wiring
//! ([`super::open_for_hosts`]); the only stand-in is the vault behind it.

use super::stand_in::{self, StandIn};
use super::vault::Service;
use serde_json::{json, Value};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

/// What a stand-in auth plugin does in its host, as JavaScript: wait for the accessor,
/// take anthropic-auth's client, list, read a credential in its share with the
/// `min_ttl_ms` common-auth asks for, try one outside it, and write what it saw to
/// `report`. A file that defines it imports `writeFileSync` from `node:fs`.
pub(crate) const PROBE: &str = r#"
async function probeVault(report) {
  const accessor = Symbol.for("cortexkit.vault");
  const deadline = Date.now() + 60000;
  while (typeof globalThis[accessor] !== "function") {
    if (Date.now() > deadline) {
      writeFileSync(report, JSON.stringify({ failed: "the host installed no vault accessor" }));
      return;
    }
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  const client = globalThis[accessor]("anthropic-auth");
  const result = {
    marker: process.env.CORTEXKIT_VAULT_HOST ?? null,
    environment: Object.keys(process.env)
      .filter((key) => key.startsWith("SUBC_") || key.startsWith("THALAMUS_VAULT_RELAY") || key === "CLAUSTRUM_SUBC_CONNECTION"),
  };
  try {
    result.listed = (await client.listScoped()).rows.map((row) => row.id);
    result.served = await client.getScoped({ credentialId: "oauth:anthropic", minTtlMs: 300000 });
    try {
      await client.getScoped({ credentialId: "chatgpt:openai" });
      result.outside = "served";
    } catch (error) {
      result.outside = { code: error.code, class: error.class, action: error.action, message: error.message };
    }
  } catch (error) {
    result.failed = String(error?.code ?? error);
  } finally {
    client.close();
  }
  writeFileSync(report, JSON.stringify(result));
}
"#;

/// Wait up to `seconds` for the probe's report at `path`.
pub(crate) async fn report(path: &Path, seconds: u64) -> Value {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(seconds);
    loop {
        if let Ok(bytes) = std::fs::read(path) {
            return serde_json::from_slice(&bytes).unwrap();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the stand-in auth plugin wrote no report at {}",
            path.display()
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// What the probe saw: its share, the vault's receipt field for field, `not_found` for a
/// credential outside its share, the hosted marker and no vault connection or relay
/// variable left in its environment. And the vault was asked only for the credential in
/// the share, with the plugin's own `min_ttl_ms`.
pub(crate) fn check(report: &Value, vault: &StandIn) {
    assert!(report.get("failed").is_none(), "{report}");
    assert_eq!(report["listed"], json!(["oauth:anthropic"]), "{report}");
    let reply: Value = serde_json::from_str(&stand_in::receipt("oauth:anthropic")).unwrap();
    let result = &reply["result"];
    let served = &report["served"];
    let payload: Vec<u8> = result["payload"]
        .as_array()
        .unwrap()
        .iter()
        .map(|byte| byte.as_u64().unwrap() as u8)
        .collect();
    assert_eq!(served["material"], String::from_utf8(payload).unwrap());
    for (wire, client) in [
        ("credential_id", "credentialId"),
        ("account_id", "accountId"),
        ("project_id", "projectId"),
        ("record_version", "recordVersion"),
        ("expires_at_ms", "expiresAtMs"),
        ("email", "email"),
        ("org_name", "orgName"),
    ] {
        assert_eq!(
            served[client], result[wire],
            "{client} isn't the vault's {wire}"
        );
    }
    assert_eq!(
        served.as_object().unwrap().len(),
        result.as_object().unwrap().len(),
        "the receipt has fields the vault's reply hasn't: {served}"
    );
    let outside = &report["outside"];
    assert_eq!(
        (&outside["code"], &outside["class"], &outside["action"]),
        (&json!("not_found"), &json!("permanent"), &json!("gone")),
        "{report}"
    );
    assert!(
        !outside["message"].as_str().unwrap().contains("chatgpt"),
        "{outside}"
    );
    assert_eq!(report["marker"], "thalamus");
    assert_eq!(
        report["environment"],
        json!([]),
        "the plugin's environment still holds these"
    );
    assert_eq!(
        vault.sent(Service::Claustrum, "credential.get_scoped"),
        [json!({"method": "credential.get_scoped",
            "params": {"credential_id": "oauth:anthropic", "min_ttl_ms": 300000}})]
    );
}

/// The shared OpenCode 2 server, started by the module with the relay switched on, loads
/// a stand-in auth plugin that reads its share through the accessor.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.2.3 in THALAMUS_OPENCODE2_BIN"]
async fn real_opencode2_auth_plugin_reads_its_share_through_the_vault_relay() {
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .with_test_writer()
        .try_init();
    let executable = std::path::PathBuf::from(
        std::env::var_os("THALAMUS_OPENCODE2_BIN")
            .expect("set THALAMUS_OPENCODE2_BIN to OpenCode 2.2.3"),
    );
    let repo = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    // A short label: the relay's socket path lives under it.
    let root = crate::tests::scratch::scratch("vr");
    std::fs::write(
        root.join("config.json"),
        r#"{"vault_relay": {"enabled": true}}"#,
    )
    .unwrap();
    let plugin = root.join("stand-in-auth");
    std::fs::create_dir_all(&plugin).unwrap();
    std::fs::write(
        plugin.join("package.json"),
        r#"{"name": "vault-relay-stand-in-auth", "private": true, "type": "module", "main": "./index.mjs"}"#,
    )
    .unwrap();
    let probe = root.join("probe.json");
    std::fs::write(
        plugin.join("index.mjs"),
        [
            r#"import { writeFileSync } from "node:fs";"#,
            PROBE,
            r#"let started = false;
export default {
  id: "vault-relay-stand-in-auth",
  async setup() {
    if (started) return;
    started = true;
    void probeVault(process.env.VAULT_RELAY_TEST_REPORT);
  },
};
"#,
        ]
        .join("\n"),
    )
    .unwrap();
    let (_, ledger) = crate::tests::open(&root.join("store.db"));
    let host = crate::opencode2::Opencode2Host::new(
        ledger,
        crate::opencode2::Config {
            executable,
            plugin: repo.join("opencode2-plugin/thalamus"),
            providers: json!({}),
            hosts: crate::opencode2::Hosts {
                plugins: vec![plugin],
                env: [
                    ("VAULT_RELAY_TEST_REPORT", probe.to_str().unwrap()),
                    // A vault setting the configuration still names: the relay replaces it.
                    ("CLAUSTRUM_SUBC_CONNECTION", "/vault/claustrum.json"),
                ]
                .into_iter()
                .map(|(name, value)| (name.to_owned(), value.to_owned()))
                .collect(),
                ..Default::default()
            },
        },
        &root,
    );
    let vault = StandIn::new();
    let shared = vault.clone();
    let relay = super::open_for_hosts(
        &root,
        move || -> Arc<dyn super::Vault> { shared },
        Some(&host),
    )
    .unwrap()
    .expect("the configuration turns the relay on")
    .relay
    .expect("the relay started");
    // The plugin's link to the module's head endpoint: no session runs, so nothing calls it.
    host.set_link(crate::opencode2::PluginLink {
        url: "http://127.0.0.1:9".into(),
        token: "plugin-link-token".into(),
    });
    host.start_server()
        .await
        .unwrap_or_else(|error| panic!("the OpenCode 2 server did not start: {error}"));
    let seen = report(&probe, 90).await;
    host.shutdown().await;
    drop(relay);
    check(&seen, &vault);
}
