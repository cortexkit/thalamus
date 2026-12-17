//! claustrum-auth's `google-platform` provider on a real OpenCode 2: the models it
//! serves with a Gemini API key are listed under the fleet provider `google`, and a run
//! routed to `google/<id>` runs on `google-platform/<id>`.
//!
//! By default a stand-in registers `google-platform` with one model, as a configured
//! provider that sends to the rig's loopback model with a fixture key. Setting
//! `THALAMUS_TEST_OPENCODE_GOOGLE_PLATFORM_PLUGIN` to claustrum-auth's OpenCode plugin
//! loads that plugin instead, reading the key `apikey:google` from the stand-in vault;
//! `THALAMUS_TEST_GOOGLE_PLATFORM_MODEL` then names one of its models.

use super::*;

const MODEL: &str = "gemini-platform-fixture";
const KEY: &str = "gemini-vault-fixture-key";
const CREDENTIAL: &str = "apikey:google";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.5.1 in THALAMUS_OPENCODE2_BIN and python3; a stand-in google-platform provider unless THALAMUS_TEST_OPENCODE_GOOGLE_PLATFORM_PLUGIN names claustrum-auth"]
async fn real_opencode2_runs_google_models_on_claustrums_google_platform_provider() {
    use subc_protocol::{Flags, Frame, FrameType, Priority};

    let plugin = std::env::var_os("THALAMUS_TEST_OPENCODE_GOOGLE_PLATFORM_PLUGIN")
        .map(|path| std::fs::canonicalize(path).unwrap());
    let model =
        std::env::var("THALAMUS_TEST_GOOGLE_PLATFORM_MODEL").unwrap_or_else(|_| MODEL.into());
    let stand_in = plugin.is_none();
    let hosts = crate::opencode2::Hosts {
        plugins: plugin.iter().cloned().collect(),
        ..Default::default()
    };
    let rig = Rig::start_configured_host(
        "opencode2-google-platform",
        None,
        hosts,
        false,
        (!stand_in).then_some(true),
        (None, None),
        |_, config| {
            let providers = &mut config.providers;
            providers["enabled_providers"]
                .as_array_mut()
                .unwrap()
                .push(json!("google-platform"));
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
    let listed = |answer: &Value| {
        answer["serves"]["harnesses"]["opencode2"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|entry| {
                entry["provider"] == "google"
                    && entry["models"]
                        .as_array()
                        .is_some_and(|models| models.contains(&json!(model)))
            })
    };
    let described = tokio::time::timeout(std::time::Duration::from_secs(90), async {
        loop {
            let raw = rig.runner.dispatch(&unbound, request).await.unwrap();
            let answer: Value = serde_json::from_str(&raw).unwrap();
            if listed(&answer) {
                break (raw, answer);
            }
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }
    })
    .await;
    let (raw, answer) = described.expect("OpenCode 2 must list the google-platform model");
    let roster = answer["serves"]["harnesses"]["opencode2"]
        .as_array()
        .unwrap();
    assert!(
        roster
            .iter()
            .all(|entry| entry["provider"] != "google-platform"),
        "{roster:?}"
    );
    let oc_raw = rig.runner.dispatch(&binding, request).await.unwrap();

    // A run routed to the fleet model runs on the API-key provider. The stand-in answers
    // in another API's format, so OpenCode retries the reply: the run is not waited out.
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
            break Err(format!(
                "run {run}: session {session}; captures {:?}",
                rig.captures()
            ));
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    };
    rig.running.shutdown().await;
    if let Err(error) = reached {
        panic!("the run did not reach google-platform's {model}: {error}");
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
