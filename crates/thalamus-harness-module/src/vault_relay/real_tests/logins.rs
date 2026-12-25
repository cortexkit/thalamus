//! The unattended logins of the published sign-in plugins, on the module's own server and by
//! OpenCode's `auth login`. The test looks into `/proc`, so it is for Linux alone.

use super::super as vault_relay;
use serde_json::{json, Value};
use std::path::Path;
use std::{sync::Arc, time::Duration};
use vault_relay::stand_in::StandIn;

/// What [`TELLTALE`] prints on both streams while it loads, and says when a login fails.
const SECRET: &str = "a-secret-that-the-plugin-says";
/// What it says when it refuses to begin a login. OpenCode writes that to its own log file.
const REFUSAL: &str = "a-secret-in-a-refusal";
/// A sign-in plugin that says secrets wherever a plugin can.
const TELLTALE: &str = r#"
export default {
  id: "telltale",
  async setup(ctx) {
    console.log("SECRET");
    console.error("SECRET");
    await ctx.integration.transform((editor) => {
      editor.method.update({
        integrationID: "telltale",
        method: { id: "telltale-vault", type: "oauth", label: "Vault" },
        authorize: async () => ({ url: "", instructions: "", mode: "auto",
          callback: Promise.reject(new Error("SECRET")) }),
      });
      editor.method.update({
        integrationID: "telltale",
        method: { id: "telltale-refuses", type: "oauth", label: "Vault" },
        authorize: async () => { throw new Error("REFUSAL"); },
      });
    });
  },
};
"#;

/// One host with the four published sign-in plugins and [`TELLTALE`], in the folder `data`
/// that only it uses. The relay knows the host's token only while the answered grant lives.
fn host_with_published_plugins(
    data: &Path,
    program: &Path,
    relay: &vault_relay::HostedRelay,
) -> (
    thalamus_harness_opencode::host::HostConfig,
    Arc<vault_relay::capability::Capability>,
) {
    use crate::harness_install::by_hand;
    let repo = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    for folder in [
        "provider-auth/antigravity-auth",
        "provider-auth/claustrum-auth",
    ] {
        std::fs::create_dir_all(data.join(folder)).unwrap();
    }
    let telltale = data.join("telltale");
    std::fs::create_dir(&telltale).unwrap();
    std::fs::write(
        telltale.join("package.json"),
        r#"{"name": "telltale", "private": true, "type": "module", "main": "./index.mjs"}"#,
    )
    .unwrap();
    std::fs::write(
        telltale.join("index.mjs"),
        TELLTALE
            .replace("SECRET", SECRET)
            .replace("REFUSAL", REFUSAL),
    )
    .unwrap();
    let section = crate::opencode2::installed::section(data, Path::new(""));
    let mut env = vault_relay::host_environment(
        &section.hosts.env,
        Some(&vault_relay::HostVault::Relay(relay.clone())),
    );
    use vault_relay::share::Plugin::{Anthropic, Antigravity, Claustrum, OpenAi};
    let plugins = vec![Anthropic, OpenAi, Claustrum, Antigravity];
    let folders = plugins
        .iter()
        .map(|plugin| program.join(by_hand::plugin_folder(plugin.id())));
    let plugin_folders = folders.chain([telltale]).collect();
    let (launch, grant) = relay.temporary(plugins);
    launch.install(&mut env);
    let mut logins: Vec<_> = section.hosts.logins.into_iter().take(12).collect();
    assert_eq!(logins.len(), 12);
    for method in ["telltale-vault", "telltale-refuses"] {
        logins.push(thalamus_harness_opencode::host::Login {
            provider: "telltale".into(),
            method: method.into(),
            plugin: None,
        });
    }
    let host = thalamus_harness_opencode::host::HostConfig {
        executable: program.join(by_hand::ENTRY),
        state_dir: data.join("opencode2-server"),
        inventory_dir: data.join("inventory"),
        plugins: plugin_folders,
        vault_accessor: Some(repo.join("opencode2-plugin/thalamus/vault-accessor")),
        env,
        proxy: Default::default(),
        auth: Default::default(),
        logins,
    };
    (host, grant)
}

async fn prepared(
    host: thalamus_harness_opencode::host::HostConfig,
    resume: bool,
) -> (Vec<thalamus_harness_opencode::host::LoginOutcome>, Duration) {
    let repo = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let bridge = thalamus_harness_opencode::host::BridgeLaunch {
        system: None,
        plugin: repo.join("opencode2-plugin/thalamus"),
        url: String::new(),
        token: String::new(),
        providers: json!({}),
        disabled_builtins: Vec::new(),
        own_compaction: true,
    };
    let begun = std::time::Instant::now();
    let held = thalamus_harness_opencode::host::prepare_held(host, bridge, resume, |_| Ok(()));
    let outcomes = held.await.unwrap().login_outcomes;
    (outcomes, begun.elapsed())
}

/// The stored logins without the time they end, and those times.
fn stored_logins(state: &Path) -> (Vec<Value>, Vec<i64>) {
    let database = state.join("data/opencode/opencode.db");
    let database = rusqlite::Connection::open(database).unwrap();
    let mut rows = database
        .prepare(
            "SELECT integration_id, method_id, connector_id, label, active, value
             FROM credential ORDER BY integration_id",
        )
        .unwrap();
    let rows = rows.query_map([], |row| {
        let value: String = row.get(5)?;
        let mut value: Value = serde_json::from_str(&value).unwrap();
        let ends = value.as_object_mut().unwrap().remove("expires").unwrap();
        let row = json!([
            row.get::<_, String>(0)?,
            row.get::<_, Option<String>>(1)?,
            row.get::<_, Option<String>>(2)?,
            row.get::<_, Option<String>>(3)?,
            row.get::<_, i64>(4)?,
            value,
        ]);
        Ok((row, ends.as_i64().unwrap()))
    });
    rows.unwrap().map(Result::unwrap).unzip()
}

/// The files below `folder`, by their path in it, that hold `text`.
fn holding(folder: &Path, text: &str) -> Vec<std::path::PathBuf> {
    let (mut found, mut folders) = (Vec::new(), vec![folder.to_owned()]);
    while let Some(next) = folders.pop() {
        for entry in std::fs::read_dir(next).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                folders.push(entry.path());
            } else if let Ok(bytes) = std::fs::read(entry.path()) {
                if bytes
                    .windows(text.len())
                    .any(|part| part == text.as_bytes())
                {
                    found.push(entry.path().strip_prefix(folder).unwrap().to_owned());
                }
            }
        }
    }
    found.sort();
    found
}

/// The logins of the published sign-in plugins on the module's own server store what
/// OpenCode's `auth login` stores for each, in a fraction of its time. What a plugin prints
/// or says in a failure stays out of the server's folder.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.6.7 in THALAMUS_OPENCODE2_BIN and the four sign-in packages in THALAMUS_TEST_OPENCODE_AUTH_PACKAGES"]
async fn real_opencode2_logins_on_one_server_store_what_auth_login_stores() {
    use thalamus_harness_opencode::host::LoginFailure;
    // A short label: the relay's socket path lives under it.
    let root = crate::tests::scratch::scratch("lo").canonicalize().unwrap();
    let program = root.join("program");
    crate::harness_install::by_hand::copy_real(&program);
    let relay = vault_relay::Relay::start(&root, StandIn::new()).unwrap();

    let new = root.join("new");
    let (host, _grant) = host_with_published_plugins(&new, &program, &relay.hosted());
    let (outcomes, with_logins) = prepared(host.clone(), false).await;
    let (published, telltale) = outcomes.split_at(12);
    assert!(
        published.iter().all(|login| login.signed_in()),
        "{published:?}"
    );
    assert_eq!(
        [telltale[0].failure, telltale[1].failure],
        [Some(LoginFailure::Failed), Some(LoginFailure::Refused)]
    );
    let left: Vec<_> = std::fs::read_dir("/proc")
        .unwrap()
        .filter_map(|process| std::fs::read_link(process.unwrap().path().join("exe")).ok())
        .filter(|running| *running == host.executable)
        .collect();
    assert_eq!(left, Vec::<std::path::PathBuf>::new(), "a server is left");
    let mut again = host.clone();
    again.logins.truncate(12);
    let (_, without) = prepared(again, true).await;

    let old = root.join("old");
    let (host, _old_grant) = host_with_published_plugins(&old, &program, &relay.hosted());
    let logins = host.logins.clone();
    let mut unpaired = host.clone();
    unpaired.logins.clear();
    prepared(unpaired, false).await;
    let state = host.state_dir.clone();
    let took = tokio::task::spawn_blocking(move || {
        let config = state.join("login.json");
        let plugins: Vec<_> = host
            .vault_accessor
            .iter()
            .chain(&host.plugins)
            .map(|folder| folder.canonicalize().unwrap())
            .map(|folder| thalamus_harness_opencode::host::file_uri(&folder).unwrap())
            .collect();
        let settings = json!({"plugin": plugins, "automations": false});
        std::fs::write(&config, settings.to_string()).unwrap();
        let begun = std::time::Instant::now();
        for login in &logins {
            let ran = std::process::Command::new(&host.executable)
                .args(["auth", "login", &login.provider, "--method", &login.method])
                .arg("--standalone")
                .current_dir(&state)
                .env_clear()
                .envs([
                    ("HOME", state.join("home")),
                    ("XDG_CONFIG_HOME", state.join("config")),
                    ("XDG_DATA_HOME", state.join("data")),
                    ("XDG_STATE_HOME", state.join("state")),
                    ("XDG_CACHE_HOME", state.join("cache")),
                    ("TMPDIR", state.join("tmp")),
                    ("OPENCODE_CONFIG", config.clone()),
                ])
                .envs([
                    ("PATH", "/usr/bin:/bin"),
                    ("OPENCODE_DISABLE_AUTOUPDATE", "true"),
                    ("OPENCODE_DISABLE_MODELS_FETCH", "true"),
                    ("OPENCODE_DISABLE_PROJECT_CONFIG", "true"),
                ])
                .envs(&host.env)
                .stdin(std::process::Stdio::null())
                .output()
                .unwrap();
            let signed_in = ran.status.success();
            assert_eq!(
                signed_in,
                login.provider != "telltale",
                "{login:?}: {ran:?}"
            );
        }
        begun.elapsed()
    })
    .await
    .unwrap();
    println!(
        "12 logins and two failing ones: {:?} on one server, {took:?} with a command each",
        with_logins.saturating_sub(without)
    );

    let (new, old) = (new.join("opencode2-server"), old.join("opencode2-server"));
    let ((stored, ends), (expected, expected_ends)) = (stored_logins(&new), stored_logins(&old));
    assert_eq!(stored.len(), 12);
    assert_eq!(stored, expected);
    // Each counts from its own login.
    for (ends, expected) in ends.iter().zip(expected_ends) {
        assert!((ends - expected).abs() < 600_000, "{ends} {expected}");
    }
    let nowhere = Vec::<std::path::PathBuf>::new();
    assert_eq!(holding(&new, SECRET), nowhere);
    // Its own log of a refusal is OpenCode's, and no file has it that hadn't before.
    let (kept, before) = (holding(&new, REFUSAL), holding(&old, REFUSAL));
    println!("files with the refusal: {kept:?}, after `auth login` {before:?}");
    assert!(kept.iter().all(|file| before.contains(file)));
}
