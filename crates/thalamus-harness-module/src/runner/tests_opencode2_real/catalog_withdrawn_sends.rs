//! The real sign-in plugins on a real OpenCode 2 whose model catalog is withdrawn while a
//! reply streams. The reply finishes, and the next request of the same turn is refused
//! before anything is sent, for each plugin and for a provider none of them serves.
//!
//! `THALAMUS_TEST_OPENCODE_AUTH_PACKAGES` holds one install per sign-in plugin, laid out like
//! the live ones: `anthropic-auth/node_modules/@cortexkit/opencode-anthropic-auth`, and the
//! same for `openai-auth` and `claustrum-auth`, all with the catalog check. The vault and
//! every provider are loopback stand-ins.

use super::*;
use crate::catalog_trust::tests::{recover_with, verified, withdrawn, write_trust};
use crate::model_facts::{publish_trusted_models, publish_trusted_version};
use crate::vault_relay::stand_in::{StandIn, ACCOUNT};
use std::io::BufRead;
use std::time::Duration;
use thalamus_harness_opencode::host::Login;

const CASES: [(&str, &str, &str); 4] = [
    ("anthropic", "claude-sonnet-5-5", "oauth:anthropic"),
    ("openai", "gpt-example", "chatgpt:openai"),
    ("deepseek", "deepseek-fixture", "apikey:deepseek"),
    ("plain", "plain-fixture", ""),
];

pub(super) struct Upstream(std::process::Child, pub(super) u16);

impl Drop for Upstream {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

impl Upstream {
    pub(super) fn start(folder: &std::path::Path) -> Self {
        let script = folder.join("upstream.py");
        std::fs::write(
            &script,
            include_str!("../../pi_hosted/tests/real/sign_in_plugins/streaming_upstream.py"),
        )
        .unwrap();
        let mut child = std::process::Command::new("python3")
            .arg(script)
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let mut port = String::new();
        std::io::BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut port)
            .unwrap();
        Self(child, port.trim().parse().unwrap())
    }

    pub(super) fn captures(&self) -> Vec<Value> {
        crate::pi_head::open::tests::captures(self.1)
    }

    pub(super) fn release(&self) {
        crate::pi_head::open::tests::release_held_reply(self.1);
    }
}

/// The test's own plugins around the sign-in plugins. The first replaces `fetch`, which the
/// plugins use, and refuses every address but the providers' own. OpenCode sends model
/// requests itself, past that `fetch`, so the last one moves each to `upstream` after the
/// sign-in plugins have checked where it goes.
pub(super) fn loopback_plugins(folder: &std::path::Path) -> [std::path::PathBuf; 2] {
    let fetch = concat!(
        include_str!("../../pi_hosted/tests/real/sign_in_plugins/loopback-fetch.mjs"),
        "\nexport default {id: 'loopback-fetch', async setup() {}};\n"
    );
    let send = r#"import { appendFileSync } from "node:fs";
export default {id: "loopback-send", async setup(ctx) {
  await ctx.session.hook("http.request", async (event) => {
    const url = new URL(event.request.url);
    if (url.hostname === "127.0.0.1") return;
    appendFileSync(process.env.PI_TEST_FETCH_LOG, `sent ${url.origin}${url.pathname}\n`);
    event.request = new Request(new URL(url.pathname + url.search, process.env.PI_TEST_UPSTREAM), {
      method: event.request.method, headers: event.request.headers,
      body: await event.request.arrayBuffer(),
    });
  });
}};
"#;
    [("loopback-fetch", fetch), ("loopback-send", send)].map(|(name, source)| {
        let plugin = folder.join(name);
        std::fs::create_dir_all(&plugin).unwrap();
        std::fs::write(
            plugin.join("package.json"),
            r#"{"type":"module","main":"index.mjs"}"#,
        )
        .unwrap();
        std::fs::write(plugin.join("index.mjs"), source).unwrap();
        plugin
    })
}

/// The models of the providers whose sign-in plugins serve what the host already lists.
fn model_list() -> Value {
    let listed = |provider: &str, npm: &str, model: &str| {
        json!({"id": provider, "name": provider, "env": [], "npm": npm, "models": {model: {
            "id": model, "name": model, "release_date": "2026-07-09",
            "attachment": false, "reasoning": false, "tool_call": true, "temperature": false,
            "limit": {"context": 200_000, "output": 32_000},
            "modalities": {"input": ["text"], "output": ["text"]}
        }}})
    };
    json!({
        "anthropic": listed("anthropic", "@ai-sdk/anthropic", CASES[0].1),
        "openai": listed("openai", "@ai-sdk/openai", CASES[1].1),
    })
}

async fn run_status(rig: &Rig, binding: &crate::runner::Binding, run: &Value) -> Value {
    let body = json!({"method":"run.status", "params":{"run_id": run}}).to_string();
    let status = match Box::pin(rig.runner.dispatch(binding, body.as_bytes())).await {
        Ok(reply) => serde_json::from_str(&reply).unwrap(),
        Err(refusal) => json!(format!("{refusal:?}")),
    };
    let path = format!("/api/session/{}/message", native_of(rig, binding));
    let messages = server_api(rig, "GET", &path, None);
    let replies: Vec<Value> = messages["data"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|row| row["type"] == "assistant")
        .map(|row| json!({"retry": row["retry"], "error": row["error"]}))
        .collect();
    json!({"status": status, "replies": replies})
}

pub(super) fn server_logs(root: &std::path::Path) -> String {
    let mut text = String::new();
    let mut folders = vec![root.to_owned()];
    while let Some(folder) = folders.pop() {
        for entry in std::fs::read_dir(folder).into_iter().flatten().flatten() {
            let path = entry.path();
            if path.is_dir() {
                folders.push(path);
            } else if path.extension().is_some_and(|kind| kind == "log") {
                let log =
                    String::from_utf8_lossy(&std::fs::read(&path).unwrap_or_default()).into_owned();
                let lines: Vec<&str> = log
                    .lines()
                    .filter(|line| {
                        !line.contains("level=INFO") && !line.contains("configuration normal")
                    })
                    .collect();
                text += &format!(
                    "\n{}:\n{}",
                    path.display(),
                    lines[lines.len().saturating_sub(40)..].join("\n")
                );
            }
        }
    }
    text
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode in THALAMUS_OPENCODE2_BIN, THALAMUS_TEST_HOLDER_IMAGE, python3 and the sign-in packages with the catalog check in THALAMUS_TEST_OPENCODE_AUTH_PACKAGES"]
async fn real_opencode2_sends_nothing_after_its_model_catalog_is_withdrawn() {
    let packages = std::path::PathBuf::from(
        std::env::var_os("THALAMUS_TEST_OPENCODE_AUTH_PACKAGES")
            .expect("THALAMUS_TEST_OPENCODE_AUTH_PACKAGES holds one install per sign-in plugin"),
    );
    let folder = crate::tests::scratch::scratch("catalog-withdrawn-sends");
    let upstream = Upstream::start(&folder);
    let trace = folder.join("fetch.log");
    let login = |provider: &str, method: &str, plugin: &str| Login {
        provider: provider.into(),
        method: method.into(),
        plugin: Some(plugin.into()),
    };
    let [first, last] = loopback_plugins(&folder);
    let mut plugins = vec![first];
    plugins.extend(
        // The vault relay knows a plugin by the name of the folder it is installed in.
        ["anthropic-auth", "openai-auth", "claustrum-auth"].map(|name| {
            packages
                .join(name)
                .join("node_modules/@cortexkit")
                .join(format!("opencode-{name}"))
                .canonicalize()
                .unwrap()
        }),
    );
    plugins.push(last);
    let origin = format!("http://127.0.0.1:{}", upstream.1);
    let hosts = crate::opencode2::Hosts {
        plugins,
        logins: vec![
            login("anthropic", "native-claude-vault", "anthropic-auth"),
            login("openai", "openai-auth-vault", "openai-auth"),
            login("deepseek", "claustrum-auth", "claustrum-auth"),
        ],
        env: [
            ("PI_TEST_UPSTREAM".to_owned(), origin.clone()),
            ("PI_TEST_FETCH_LOG".to_owned(), trace.display().to_string()),
            (
                "CORTEXKIT_OPENAI_AUTH_CODEX_ENDPOINT".to_owned(),
                format!("{origin}/codex/responses"),
            ),
        ]
        .into(),
        ..Default::default()
    };
    let mut period = 0_i64;
    let mut next_period = || {
        period += 1;
        (41 + period, format!("{period:02x}").repeat(16))
    };
    let (version, id) = next_period();
    let rig = Rig::start_configured_host(
        "octrustsends",
        None,
        hosts,
        false,
        Some(true),
        (None, None),
        |root, config| {
            let state = root.join("sign-in-state");
            std::fs::create_dir_all(&state).unwrap();
            for (name, file) in [
                ("OPENCODE_CLAUSTRUM_AUTH_STATE_DIR", "claustrum"),
                ("OPENCODE_OPENAI_AUTH_FILE", "openai.json"),
                ("OPENCODE_OPENAI_AUTH_STATE_FILE", "openai-state.json"),
            ] {
                config
                    .hosts
                    .env
                    .insert(name.into(), state.join(file).display().to_string());
            }
            // The test has no network, so the host reads its model list from a file.
            let models = root.join("models.json");
            std::fs::write(&models, model_list().to_string()).unwrap();
            config
                .hosts
                .env
                .insert("OPENCODE_MODELS_PATH".into(), models.display().to_string());
            let fixture = |name: &str| json!({name: {"name": name, "limit": {"context": 32768, "output": 1024}}});
            let providers = &mut config.providers;
            let enabled = providers["enabled_providers"].as_array_mut().unwrap();
            enabled.extend(CASES.iter().map(|(provider, ..)| json!(provider)));
            providers["provider"]["deepseek"] = json!({
                "npm": "@ai-sdk/openai-compatible", "name": "DeepSeek",
                "options": {"baseURL": "https://api.deepseek.com/v1"},
                "models": fixture("deepseek-fixture"),
            });
            providers["provider"]["plain"] = json!({
                "npm": "@ai-sdk/openai-compatible", "name": "Plain",
                "options": {"baseURL": format!("{origin}/v1"), "apiKey": "plain-fixture-key"},
                "models": fixture("plain-fixture"),
            });
            publish_trusted_version(root, version, false, Some(&id));
            write_trust(root, &verified(&id));
        },
    )
    .await;
    let vault = &rig.vault.as_ref().unwrap().vault;
    vault.serve_account("oauth:anthropic", "anthropic-vault-fixture-token");
    vault.serve_account("chatgpt:openai", &StandIn::chatgpt_token());
    vault.serve_account("apikey:deepseek", "deepseek-vault-fixture-key");
    vault.refresh_usage();
    let config = Arc::new(crate::config::LaunchConfig {
        model_facts_enabled: true,
        opencode2: Some(rig.config.clone()),
        ..Default::default()
    });
    let compat = Arc::new(crate::wire::start_compat(&rig.root, config.clone()));
    rig.running.host().set_compat(compat.clone());
    let routing = crate::routing::tests::Fake::new();
    rig.runner
        .set_routing(crate::routing::Relay::new(routing.clone()));

    for (provider, model, credential) in CASES {
        *routing.answer.lock().unwrap() = Ok(json!({"account": {
            "account_id": ACCOUNT, "credential_id": credential,
        }}));
        let binding = rig.binding(&format!("ses_trust_{provider}"));
        let send = |name: &str, prompt: &str| {
            json!({"send_id": format!("{provider}-{name}"), "prompt": prompt,
                "model": {"provider": provider, "model": model}, "plan": plan(&["prefrontal-core"])})
        };
        let before = upstream.captures().len();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(90);
        // A new server's plugins sign in before their models can be chosen.
        let run = loop {
            let body = json!({"method":"session.send", "params":send("cut", "HOLD this reply.")});
            let reply = Box::pin(rig.runner.dispatch(&binding, body.to_string().as_bytes())).await;
            match reply.map(|reply| serde_json::from_str::<Value>(&reply).unwrap()) {
                Ok(reply) if !reply["run_id"].is_null() => break reply["run_id"].clone(),
                Err(refusal) if refusal.code != "transient" => panic!("{provider}: {refusal:?}"),
                reply => assert!(
                    tokio::time::Instant::now() < deadline,
                    "{provider} never started: {reply:?}; fetch log: {}; server: {}",
                    std::fs::read_to_string(&trace).unwrap_or_default(),
                    server_logs(&rig.root),
                ),
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        };
        while upstream.captures().len() == before {
            assert!(
                tokio::time::Instant::now() < deadline,
                "{provider}: no request arrived for {}; fetch log: {}; server: {}",
                run_status(&rig, &binding, &run).await,
                std::fs::read_to_string(&trace).unwrap_or_default(),
                server_logs(&rig.root)
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let server = rig.running.server_pid().await.unwrap();

        write_trust(&rig.root, &withdrawn());
        compat.trust.expire();
        // A plugin reuses the trust file it read for one second.
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        upstream.release();
        let status = settle(&rig.runner, &binding, &run, 90).await;
        eprintln!("{provider} ended: {status}");
        // Long enough to see a retry go out.
        tokio::time::sleep(Duration::from_secs(8)).await;
        assert_eq!(
            upstream.captures().len(),
            before + 1,
            "{provider} sent a request under a withdrawn catalog: {status}; {:?}",
            upstream.captures()
        );
        assert_ne!(status["state"], "completed", "{provider}: {status}");
        let body = json!({"method":"session.send", "params":send("while-withdrawn", "Hello.")})
            .to_string();
        let refused = Box::pin(rig.runner.dispatch(&binding, body.as_bytes()))
            .await
            .unwrap_err();
        assert_eq!(refused.code, "catalog_withdrawn", "{refused:?}");

        let (version, id) = next_period();
        // The next launch takes its model list from the recovered facts.
        let paths = publish_trusted_models(&rig.root, version, Some(&model_list()), Some(&id));
        recover_with(&rig.root, &compat, config.clone(), &id, paths);
        new_server(&rig, server).await;
        let status = loop {
            // The new server's plugins sign in first here too.
            let body = json!({"method":"session.send", "params":send("after", "Say done.")});
            match Box::pin(rig.runner.dispatch(&binding, body.to_string().as_bytes())).await {
                Err(refusal) if refusal.code == "transient" => {
                    assert!(
                        tokio::time::Instant::now() < deadline + Duration::from_secs(120),
                        "{provider} never recovered: {refusal:?}; fetch log: {}; server: {}",
                        std::fs::read_to_string(&trace).unwrap_or_default(),
                        server_logs(&rig.root)
                    );
                    tokio::time::sleep(Duration::from_millis(250)).await;
                }
                Err(refusal) => panic!("{provider}: {refusal:?}"),
                Ok(_) => break rig.turn(&binding, send("after", "Say done.")).await,
            }
        };
        assert_eq!(status["state"], "completed", "{provider}: {status}");
        assert_eq!(upstream.captures().len(), before + 2, "{provider}");
    }
    eprintln!(
        "fetches: {}",
        std::fs::read_to_string(&trace).unwrap_or_default()
    );
    rig.running.shutdown().await;
}
