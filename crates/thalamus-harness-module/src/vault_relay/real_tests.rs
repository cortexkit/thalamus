//! The relay with real hosts: an auth plugin inside a real OpenCode 2.3.0 server (and, in
//! `pi_hosted/tests/real.rs`, inside a real Pi 1.5.2 head) takes its client from the vault
//! accessor the host's Thalamus plugins install, lists and reads its share through the
//! relay, gets the vault's receipt field for field, and is refused a credential outside
//! its share. On OpenCode 2 the accessor is there while the auth plugins load, and in the
//! logins the module runs before the server starts. The relay is switched on through the
//! module's own wiring ([`super::open_for_hosts`]); the only stand-in is the vault behind
//! it.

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

/// What a stand-in auth plugin does to use the vault across module restarts, as
/// JavaScript. It waits for the accessor, takes anthropic-auth's client once and keeps it
/// for its whole life, and opens an `auth.watch_scoped` and a `usage.watch` watch on it.
/// Then it reads its credential each time the test asks, by making a file `${ask}.<n>`
/// (n counting from 0). After each event it writes everything it saw to `report`: its
/// pid, each read's record version or error code, each watch notice's `seq`, and how each
/// watch's `closed` settled, if it did (`null` while the watch is open). A file that
/// defines it imports `existsSync` and `writeFileSync` from `node:fs`.
pub(crate) const ACROSS_RESTARTS: &str = r#"
async function vaultAcrossRestarts(report, ask) {
  const accessor = Symbol.for("cortexkit.vault");
  const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
  const seen = { pid: process.pid, reads: [], notices: [], scoped: null, usage: null };
  const write = () => writeFileSync(report, JSON.stringify(seen));
  const deadline = Date.now() + 60000;
  while (typeof globalThis[accessor] !== "function") {
    if (Date.now() > deadline) {
      seen.failed = "the host installed no vault accessor";
      write();
      return;
    }
    await sleep(100);
  }
  const client = globalThis[accessor]("anthropic-auth");
  const settled = (field) => [
    (outcome) => { seen[field] = outcome?.kind ?? "resolved"; write(); },
    (error) => { seen[field] = String(error?.code ?? error); write(); },
  ];
  client.watchScoped((notice) => { seen.notices.push(notice.seq); write(); }).closed.then(...settled("scoped"));
  client.insula.watchUsage(() => {}).closed.then(...settled("usage"));
  write();
  for (let n = 0; ; n++) {
    while (!existsSync(`${ask}.${n}`)) await sleep(100);
    try {
      seen.reads.push((await client.getScoped({ credentialId: "oauth:anthropic" })).recordVersion);
    } catch (error) {
      seen.reads.push(String(error?.code ?? error));
    }
    write();
  }
}
"#;

/// Asks the [`ACROSS_RESTARTS`] probe asking at `ask` for its read number `n`.
pub(crate) fn ask_read(ask: &Path, n: usize) {
    std::fs::write(format!("{}.{n}", ask.display()), b"").unwrap();
}

/// The [`ACROSS_RESTARTS`] probe's report at `path` once `done` holds for it, waiting up
/// to `seconds`; `what` names what is waited for.
pub(crate) async fn reported(
    path: &Path,
    seconds: u64,
    what: &str,
    done: impl Fn(&Value) -> bool,
) -> Value {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(seconds);
    loop {
        let seen = std::fs::read(path)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok());
        if let Some(seen) = &seen {
            assert!(seen.get("failed").is_none(), "{seen}");
            if done(seen) {
                return seen.clone();
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {what}; the probe saw {seen:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Waits up to `seconds` until `vault` has one open watch of each service: the
/// [`ACROSS_RESTARTS`] probe's two, open on the relay that serves now.
pub(crate) async fn watches_open(vault: &StandIn, seconds: u64) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(seconds);
    while vault.open_watches(Service::Claustrum) != 1 || vault.open_watches(Service::Insula) != 1 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the probe's watches aren't open on the relay: {} auth, {} usage",
            vault.open_watches(Service::Claustrum),
            vault.open_watches(Service::Insula)
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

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
#[ignore = "needs OpenCode 2.3.0 in THALAMUS_OPENCODE2_BIN"]
async fn real_opencode2_auth_plugin_reads_its_share_through_the_vault_relay() {
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .with_test_writer()
        .try_init();
    let executable = std::path::PathBuf::from(
        std::env::var_os("THALAMUS_OPENCODE2_BIN")
            .expect("set THALAMUS_OPENCODE2_BIN to OpenCode 2.3.0"),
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
            fork_tools: false,
            drain_max_minutes: crate::config::default_drain_max_minutes(),
            executable,
            plugin: repo.join("opencode2-plugin/thalamus"),
            loader: None,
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
        &crate::module_secrets::Secrets::stand_in(),
    )
    .await
    .unwrap()
    .expect("the configuration turns the relay on")
    .relay
    .expect("the relay started");
    host.start_server()
        .await
        .unwrap_or_else(|error| panic!("the OpenCode 2 server did not start: {error}"));
    let seen = report(&probe, 90).await;
    host.shutdown().await;
    drop(relay);
    check(&seen, &vault);
}

/// A stand-in auth plugin whose OpenCode 2 login method needs no browser, as common-auth's
/// vault method: integration `vault-probe`, method `vault-probe-vault`. The login completes
/// once the plugin has listed anthropic-auth's share through the vault accessor; without
/// the accessor it fails, as common-auth's `connectVaultHost` does. Either way it writes
/// what it saw to the file `VAULT_LOGIN_TEST_REPORT` names.
const LOGIN_STAND_IN: &str = r#"import { writeFileSync } from "node:fs";

const report = process.env.VAULT_LOGIN_TEST_REPORT;
const METHOD = "vault-probe-vault";

async function connect() {
  const accessor = globalThis[Symbol.for("cortexkit.vault")];
  if (typeof accessor !== "function") {
    writeFileSync(report, JSON.stringify({ failed: "the host installed no vault accessor" }));
    throw new Error("Claustrum scoped operation unavailable: the host installed no vault accessor");
  }
  const client = accessor("anthropic-auth");
  try {
    const listed = (await client.listScoped()).rows.map((row) => row.id);
    writeFileSync(report, JSON.stringify({ listed }));
  } finally {
    client.close();
  }
  const secret = "vault-login-stand-in.placeholder";
  return { type: "oauth", methodID: METHOD, access: secret, refresh: secret, expires: Date.now() + 3_600_000 };
}

export default {
  id: "vault-login-stand-in",
  async setup(ctx) {
    await ctx.integration.transform((editor) => {
      editor.method.update({
        integrationID: "vault-probe",
        method: { id: METHOD, type: "oauth", label: "Vault" },
        authorize: async () => ({ url: "", instructions: "No browser sign-in.", mode: "auto", callback: connect() }),
      });
    });
  },
};
"#;

/// A stand-in auth plugin that reaches the vault while it loads, as openai-auth does at
/// start. Its first setup notes whether the accessor is installed and lists
/// anthropic-auth's share through it. From then on it counts every later install over the
/// accessor and checks that the accessor plugins see is still that one, writing all of it
/// to the file `VAULT_SETUP_TEST_REPORT` names every 100 ms.
const SETUP_STAND_IN: &str = r#"import { writeFileSync } from "node:fs";

const ACCESSOR = Symbol.for("cortexkit.vault");
const report = process.env.VAULT_SETUP_TEST_REPORT;
let started = false;

export default {
  id: "vault-setup-stand-in",
  async setup() {
    if (started) return;
    started = true;
    const seen = { at_setup: typeof globalThis[ACCESSOR] === "function" };
    if (seen.at_setup) {
      const client = globalThis[ACCESSOR]("anthropic-auth");
      try {
        seen.listed = (await client.listScoped()).rows.map((row) => row.id);
      } catch (error) {
        seen.failed = String(error?.code ?? error);
      } finally {
        client.close();
      }
    }
    const first = globalThis[ACCESSOR];
    let current = first;
    let installs = 0;
    Object.defineProperty(globalThis, ACCESSOR, {
      configurable: true,
      get: () => current,
      set: (value) => {
        installs += 1;
        current = value;
      },
    });
    const write = () => writeFileSync(report, JSON.stringify({
      ...seen,
      installs_after_setup: installs,
      same_accessor: typeof first === "function" && current === first,
    }));
    write();
    setInterval(write, 100).unref?.();
  },
};
"#;

/// The module's OpenCode 2 host with the vault relay switched on, a stand-in vault behind
/// it, and the stand-in auth plugin `source` loaded with `hosts`' variables and logins.
async fn relayed_host(
    root: &Path,
    source: &str,
    mut hosts: crate::opencode2::Hosts,
) -> (crate::opencode2::Opencode2Host, super::Relay, Arc<StandIn>) {
    let executable = std::path::PathBuf::from(
        std::env::var_os("THALAMUS_OPENCODE2_BIN")
            .expect("set THALAMUS_OPENCODE2_BIN to OpenCode 2.3.0"),
    );
    let repo = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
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
    std::fs::write(plugin.join("index.mjs"), source).unwrap();
    hosts.plugins = vec![plugin];
    let (_, ledger) = crate::tests::open(&root.join("store.db"));
    let host = crate::opencode2::Opencode2Host::new(
        ledger,
        crate::opencode2::Config {
            fork_tools: false,
            drain_max_minutes: crate::config::default_drain_max_minutes(),
            executable,
            plugin: repo.join("opencode2-plugin/thalamus"),
            loader: None,
            providers: json!({}),
            hosts,
        },
        root,
    );
    let vault = StandIn::new();
    let shared = vault.clone();
    let relay = super::open_for_hosts(
        root,
        move || -> Arc<dyn super::Vault> { shared },
        Some(&host),
        &crate::module_secrets::Secrets::stand_in(),
    )
    .await
    .unwrap()
    .expect("the configuration turns the relay on")
    .relay
    .expect("the relay started");
    (host, relay, vault)
}

/// The logins the module runs before the shared server starts (`opencode auth login`) load
/// the auth plugins without the Thalamus plugin, which needs the module's link. With the
/// relay on they load the vault accessor plugin first, so a login method that reaches the
/// vault lists its share through the relay, succeeds, and is recorded in the server's
/// folder as done. A missing method degrades module health until a later start can
/// sign in with that method too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.3.0 in THALAMUS_OPENCODE2_BIN"]
async fn real_opencode2_a_login_reaches_the_vault_through_the_accessor_plugin() {
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .with_test_writer()
        .try_init();
    // A short label: the relay's socket path lives under it.
    let root = crate::tests::scratch::scratch("vl");
    let report_path = root.join("login.json");
    let (host, relay, vault) = relayed_host(
        &root,
        LOGIN_STAND_IN,
        crate::opencode2::Hosts {
            env: [(
                "VAULT_LOGIN_TEST_REPORT".to_owned(),
                report_path.to_string_lossy().into_owned(),
            )]
            .into(),
            logins: vec![
                thalamus_harness_opencode::host::Login {
                    provider: "vault-probe".into(),
                    method: "vault-probe-vault".into(),
                    plugin: Some("anthropic-auth".into()),
                },
                thalamus_harness_opencode::host::Login {
                    provider: "vault-probe".into(),
                    method: "missing-method".into(),
                    plugin: Some("anthropic-auth".into()),
                },
            ],
            ..Default::default()
        },
    )
    .await;
    let host = Arc::new(host);
    let health = crate::health::Health::default();
    health.storage(None);
    health.connected(true);
    health.opencode2(&host);
    assert_eq!(health.report().0, subc_protocol::session::HealthStatus::Ok);
    host.start_server()
        .await
        .unwrap_or_else(|error| panic!("the OpenCode 2 server did not start: {error}"));
    let (status, reason, metrics) = health.report();
    assert_eq!(status, subc_protocol::session::HealthStatus::Degraded);
    let expected = "auth plugin anthropic-auth failed to sign in (vault-probe, missing-method) on the OpenCode 2 server";
    assert_eq!(reason.as_deref(), Some(expected));
    assert_eq!(
        metrics["components"]["opencode_sign_in"]["reason"],
        expected
    );
    let done = std::fs::read(root.join("opencode2-server/logins-done.json"));
    let seen = std::fs::read(&report_path);
    // The previously missing method is now available. The first method is already
    // recorded as done, so this start runs only the failed method again.
    std::fs::write(
        root.join("stand-in-auth/index.mjs"),
        LOGIN_STAND_IN.replace(
            "const METHOD = \"vault-probe-vault\";",
            "const METHOD = \"missing-method\";",
        ),
    )
    .unwrap();
    host.restart_server().await.unwrap();
    let (status, reason, metrics) = health.report();
    assert_eq!(
        status,
        subc_protocol::session::HealthStatus::Ok,
        "{reason:?}"
    );
    assert_eq!(reason, None);
    assert_eq!(metrics["components"]["opencode_sign_in"]["ready"], true);
    let resumed_done: Value = serde_json::from_slice(
        &std::fs::read(root.join("opencode2-server/logins-done.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(
        resumed_done,
        json!([
            ["vault-probe", "vault-probe-vault"],
            ["vault-probe", "missing-method"]
        ])
    );
    host.shutdown().await;
    drop(relay);
    let seen: Value = serde_json::from_slice(&seen.expect("the login method never ran")).unwrap();
    assert_eq!(
        seen,
        json!({"listed": ["oauth:anthropic"]}),
        "the login saw {seen}"
    );
    let done: Value =
        serde_json::from_slice(&done.unwrap_or_else(|error| {
            panic!("no login was recorded ({error}); the login saw {seen}")
        }))
        .unwrap();
    assert_eq!(done, json!([["vault-probe", "vault-probe-vault"]]));
    assert!(!vault
        .sent(Service::Claustrum, "credential.list_scoped")
        .is_empty());
}

/// In the shared server the auth plugins load before the Thalamus plugin, whose hooks must
/// run after theirs. With the relay on, the vault accessor plugin loads before them all, so
/// an auth plugin that reaches the vault while it loads finds the accessor and lists its
/// share. The Thalamus plugin, loading later, installs no second accessor: the one the
/// auth plugin found is the one every plugin sees after the server is up.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.3.0 in THALAMUS_OPENCODE2_BIN"]
async fn real_opencode2_auth_plugins_find_the_vault_accessor_while_they_load() {
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .with_test_writer()
        .try_init();
    // A short label: the relay's socket path lives under it.
    let root = crate::tests::scratch::scratch("vs");
    let report_path = root.join("setup.json");
    let (host, relay, _vault) = relayed_host(
        &root,
        SETUP_STAND_IN,
        crate::opencode2::Hosts {
            env: [(
                "VAULT_SETUP_TEST_REPORT".to_owned(),
                report_path.to_string_lossy().into_owned(),
            )]
            .into(),
            ..Default::default()
        },
    )
    .await;
    host.start_server()
        .await
        .unwrap_or_else(|error| panic!("the OpenCode 2 server did not start: {error}"));
    // The server is admitted only once the Thalamus plugin is active, so a report written
    // after this wait was written after the Thalamus plugin loaded.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let seen = report(&report_path, 10).await;
    host.shutdown().await;
    drop(relay);
    assert_eq!(
        seen,
        json!({"at_setup": true, "listed": ["oauth:anthropic"],
            "installs_after_setup": 0, "same_accessor": true}),
        "the auth plugin saw {seen}"
    );
}
