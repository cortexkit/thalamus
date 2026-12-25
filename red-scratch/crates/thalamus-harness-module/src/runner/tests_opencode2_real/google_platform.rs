//! claustrum-auth's `google-platform` provider on a real OpenCode 2: the models it
//! serves with a Gemini API key are listed under the fleet provider `google`, and a run
//! routed to `google/<id>` runs on `google-platform/<id>`.
//!
//! By default a stand-in registers `google-platform` with one model, as a configured
//! provider that sends to the rig's loopback model with a fixture key. To exercise
//! unattended sign-in with published packages, run this ignored test on offline Linux
//! with `THALAMUS_OPENCODE2_BIN` set to the verified OpenCode 2.5.1 binary and:
//!
//! - `THALAMUS_TEST_OPENCODE_GOOGLE_PLATFORM_PLUGIN` set to the installed
//!   `node_modules/@cortexkit/opencode-claustrum-auth` directory (0.6.0 for this synthetic
//!   test only, not for rollout).
//! - `THALAMUS_TEST_GOOGLE_PLATFORM_MODEL=gemini-2.5-flash-lite`.
//! - For the mixed run, `THALAMUS_TEST_OPENCODE_ANTIGRAVITY_PLUGIN` set to a separate
//!   install's `node_modules/@cortexkit/opencode-antigravity-auth` directory (3.2.14).
//!
//! Use the unchanged package directories, not entry files or symlinks. The vault is
//! synthetic. With the installed packages this test checks the roster and native
//! session selection; only the stand-in checks request delivery, to loopback.
//! Without either package, set `THALAMUS_TEST_GOOGLE_PLATFORM_STAND_IN_OVERLAP=1`
//! to give both native providers the same Gemini model, with both pointing to loopback.

use super::*;

const MODEL: &str = "gemini-platform-fixture";
const KEY: &str = "gemini-vault-fixture-key";
const CREDENTIAL: &str = "apikey:google";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.5.1 in THALAMUS_OPENCODE2_BIN and python3; a stand-in google-platform provider unless THALAMUS_TEST_OPENCODE_GOOGLE_PLATFORM_PLUGIN names claustrum-auth"]
async fn real_opencode2_runs_google_models_on_claustrums_google_platform_provider() {
    use subc_protocol::{Flags, Frame, FrameType, Priority};
    use thalamus_harness_opencode::host::Login;

    let package_dir = |var| {
        std::env::var_os(var).map(|path| {
            let path = std::fs::canonicalize(&path)
                .unwrap_or_else(|error| panic!("{var}={path:?}: {error}"));
            assert!(
                path.is_dir(),
                "{var} must name a package directory: {path:?}"
            );
            path
        })
    };
    let plugin = package_dir("THALAMUS_TEST_OPENCODE_GOOGLE_PLATFORM_PLUGIN");
    let antigravity = package_dir("THALAMUS_TEST_OPENCODE_ANTIGRAVITY_PLUGIN");
    let stand_in = plugin.is_none();
    let stand_in_overlap =
        std::env::var_os("THALAMUS_TEST_GOOGLE_PLATFORM_STAND_IN_OVERLAP").is_some();
    assert!(
        antigravity.is_none() || !stand_in,
        "THALAMUS_TEST_OPENCODE_ANTIGRAVITY_PLUGIN also requires THALAMUS_TEST_OPENCODE_GOOGLE_PLATFORM_PLUGIN"
    );
    assert!(
        !stand_in_overlap || stand_in,
        "THALAMUS_TEST_GOOGLE_PLATFORM_STAND_IN_OVERLAP requires both package variables to be unset"
    );
    let mixed = antigravity.is_some() || stand_in_overlap;
    let model = std::env::var("THALAMUS_TEST_GOOGLE_PLATFORM_MODEL")
        .ok()
        .or_else(|| stand_in.then(|| MODEL.into()));
    let mut hosts = crate::opencode2::Hosts::default();
    if let Some(plugin) = plugin {
        hosts.plugins.push(plugin);
        // Loading the package does not make its models visible until OpenCode signs in.
        hosts.logins.push(Login {
            provider: "google-platform".into(),
            method: "claustrum-auth".into(),
            plugin: Some("claustrum-auth".into()),
        });
    }
    if let Some(plugin) = antigravity {
        hosts.plugins.push(plugin);
        hosts.logins.push(Login {
            provider: "google".into(),
            method: "antigravity-vault".into(),
            plugin: Some("antigravity-auth".into()),
        });
    }
    let rig = Rig::start_configured_host(
        "opencode2-google-platform",
        None,
        hosts,
        false,
        (!stand_in).then_some(true),
        (None, None),
        |_, config| {
            let providers = &mut config.providers;
            let enabled = providers["enabled_providers"].as_array_mut().unwrap();
            enabled.push(json!("google-platform"));
            if mixed {
                enabled.push(json!("google"));
            }
            if stand_in {
                // The rig's loopback model, at the path Google's Gemini API uses.
                let loopback = providers["provider"]["probe"]["options"]["baseURL"]
                    .as_str()
                    .unwrap()
                    .replace("/v1", "/v1beta");
                providers["provider"]["google-platform"] = json!({
                    "npm": "@ai-sdk/google",
                    "name": "Gemini API stand-in",
                    "options": {"baseURL": loopback, "apiKey": KEY},
                    "models": {MODEL: {"name": "Gemini fixture",
                        "limit": {"context": 32768, "output": 1024}}},
                });
                if stand_in_overlap {
                    // Give native google the same Gemini ID and its own Antigravity ID.
                    // A distinct fixture key distinguishes the two loopback routes.
                    let mut google = providers["provider"]["google-platform"].clone();
                    google["options"]["apiKey"] = json!("antigravity-vault-fixture-key");
                    google["models"]["antigravity-gemini-fixture"] =
                        google["models"][MODEL].clone();
                    providers["provider"]["google"] = google;
                }
            }
        },
    )
    .await;
    if let Some(vault) = &rig.vault {
        receipt(&vault.vault, CREDENTIAL, KEY);
    }

    // The serves list names the fleet provider only.
    let request = br#"{"method":"role.describe","params":{"serves":true}}"#;
    let binding = rig.binding("ses_google_platform");
    let mut unbound = crate::runner::stand_in::owner();
    unbound.identity.harness.clear();
    unbound.identity.session.clear();
    let mut last_answer = Value::Null;
    let described = tokio::time::timeout(std::time::Duration::from_secs(90), async {
        loop {
            let raw = rig.runner.dispatch(&unbound, request).await.unwrap();
            last_answer = serde_json::from_str(&raw).unwrap();
            let ids = google_model_ids(&last_answer);
            // Wait for the expected providers, not the requested package model. Once
            // the roster is ready, a bad model setting should report the available IDs.
            let ready = if stand_in && !stand_in_overlap {
                ids.into_iter().any(|id| Some(id) == model.as_deref())
            } else {
                ids.iter().any(|id| id.starts_with("gemini-"))
                    && (!mixed || ids.iter().any(|id| id.starts_with("antigravity-")))
            };
            if ready {
                break raw;
            }
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }
    })
    .await;
    let raw = described.unwrap_or_else(|_| {
        panic!(
            "OpenCode 2 did not list the expected Google models (mixed: {mixed}); last roster: {}",
            last_answer["serves"]["harnesses"]["opencode2"]
        )
    });
    let roster = last_answer["serves"]["harnesses"]["opencode2"]
        .as_array()
        .unwrap();
    assert!(
        roster
            .iter()
            .all(|entry| entry["provider"] != "google-platform"),
        "{roster:?}"
    );
    let ids = google_model_ids(&last_answer);
    if mixed {
        assert_eq!(
            roster
                .iter()
                .filter(|row| row["provider"] == "google")
                .count(),
            1,
            "expected one merged google row: {roster:?}"
        );
        assert_eq!(
            ids.iter()
                .copied()
                .collect::<std::collections::BTreeSet<_>>()
                .len(),
            ids.len(),
            "duplicate IDs in the merged google row: {ids:?}"
        );
    }
    let model = model.as_deref().filter(|id| ids.contains(id)).unwrap_or_else(|| {
        panic!(
            "Set THALAMUS_TEST_GOOGLE_PLATFORM_MODEL to a listed Gemini model (was {model:?}); OpenCode 2 fleet google IDs: {ids:?}"
        )
    });
    let oc_raw = rig.runner.dispatch(&binding, request).await.unwrap();

    // Both cases check native session selection. Only the stand-in can also prove
    // delivery: the package cases have no network route to Google. The stand-in
    // returns OpenAI-format replies, so don't wait for Gemini inference to finish.
    let run = rig
        .start_run_within(
            &binding,
            json!({"prompt": "Say hello from Gemini.", "send_id": "google-platform",
                "model": {"provider": "google", "model": model}, "plan": plan(&[])}),
            60,
        )
        .await;
    let native = native_of(&rig, &binding);
    let client = rig.running.host().fork_client().await.unwrap();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    let reached = loop {
        let session = client.session(&native).await.unwrap().unwrap();
        let selected = session["model"]["providerID"] == "google-platform"
            && session["model"]["id"] == json!(model);
        let requested = !stand_in
            || rig.captures().iter().any(|capture| {
                capture["path"]
                    .as_str()
                    .is_some_and(|path| path.contains(&format!("/models/{model}:")))
                    && capture["headers"]["x-goog-api-key"] == KEY
            });
        if selected && requested {
            break Ok(());
        }
        if tokio::time::Instant::now() > deadline {
            let failure = if selected {
                format!(
                    "no matching Gemini request with the fixture key; captures {:?}",
                    rig.captures()
                )
            } else {
                let directory = session["location"]["directory"].as_str().unwrap();
                let inventory = client.models(directory).await.map(|models| {
                    models
                        .iter()
                        .filter(|row| row["id"] == model || row["modelID"] == model)
                        .filter_map(|row| row["providerID"].as_str().map(str::to_owned))
                        .collect::<std::collections::BTreeSet<_>>()
                });
                format!(
                    "native session did not select google-platform/{model}: {session}; native providers listing {model}: {inventory:?}"
                )
            };
            break Err(failure);
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    };
    rig.running.shutdown().await;
    if let Err(error) = reached {
        panic!("run {run}: {error}");
    }
    if let Some(output) = std::env::var_os("THALAMUS_RECORD_GOOGLE_PLATFORM_SERVES") {
        let frame = Frame::build(
            FrameType::Request,
            Flags::new(false, Priority::Passive, false),
            7,
            1,
            99,
            request.to_vec(),
        )
        .unwrap();
        let output = std::path::PathBuf::from(output);
        for (file, raw) in [
            ("harness-less.opencode2.reply.json", raw),
            ("opencode2.reply.json", oc_raw),
        ] {
            std::fs::write(
                output.join(file),
                crate::wire::runner_reply(&frame, &raw).unwrap().body,
            )
            .unwrap();
        }
    }
}

fn google_model_ids(answer: &Value) -> Vec<&str> {
    answer["serves"]["harnesses"]["opencode2"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|entry| entry["provider"] == "google")
        .flat_map(|entry| entry["models"].as_array().into_iter().flatten())
        .filter_map(Value::as_str)
        .collect()
}

/// Give the stand-in vault's `credential` row a key `token` the relay hands out.
fn receipt(vault: &crate::vault_relay::stand_in::StandIn, credential: &str, token: &str) {
    let listing: Value = serde_json::from_str(&vault.listing.lock().unwrap()).unwrap();
    let record_version = listing["result"]["credentials"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["id"] == credential)
        .unwrap()["record_version"]
        .as_u64()
        .unwrap();
    vault.receipts.lock().unwrap().insert(
        credential.to_owned(),
        json!({"result": {
            "credential_id": credential, "expires_at_ms": 4_000_000_000_000_u64,
            "payload": token.as_bytes(), "record_version": record_version,
        }})
        .to_string(),
    );
}
