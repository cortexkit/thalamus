use super::*;
use crate::vault_relay::{stand_in::StandIn, vault::Service, HostVault, Relay};

const ACCOUNT: &str = "00000000-0000-4000-8000-000000000000";
const ANTHROPIC: &str = "oauth:anthropic";
const OPENAI: &str = "chatgpt:openai";
const DEEPSEEK: &str = "apikey:deepseek";
const DEEPSEEK_KEY: &str = "deepseek-vault-fixture-key";

fn prepare_on_demand_agent(rig: &Rig) -> PathBuf {
    let agent = crate::pi_hosted::sessions::prepare_agent(&rig.data, None).unwrap();
    std::fs::copy(
        agent_folder(&rig.data, "demo").join("settings.json"),
        agent.join("settings.json"),
    )
    .unwrap();
    let mut models = probe_models(rig.mock.1);
    models["providers"]["deepseek"] = json!({
        "baseUrl": "https://api.deepseek.com/v1", "api": "openai-completions",
        "models": [{"id": "deepseek-fixture", "name": "DeepSeek fixture", "input": ["text"],
            "contextWindow": 32768, "maxTokens": 1024, "reasoning": false}]
    });
    std::fs::write(agent.join("models.json"), models.to_string()).unwrap();

    // The package asks for consent interactively. Seed only that flag so the package
    // still has to find the test key in the vault listing and write the placeholder.
    let state = agent.join("claustrum-auth");
    let mut directory = std::fs::DirBuilder::new();
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut directory, 0o700);
    directory.create(&state).unwrap();
    std::fs::write(
        state.join("pi-activation.json"),
        json!({"version": 1, "providers": {"deepseek": {"consented": true, "released": false}}})
            .to_string(),
    )
    .unwrap();
    agent
}

async fn launch_on_demand(
    rig: &Rig,
    runner: &crate::runner::Runner,
    session: &str,
) -> crate::runner::Binding {
    let mut owner = crate::runner::stand_in::owner();
    owner.identity.harness = "pi".into();
    owner.identity.session = session.into();
    owner.set_folder(rig.data.parent().unwrap().join("work"));
    assert!(runner
        .session(&owner.session_ref().unwrap())
        .unwrap()
        .is_none());
    let sent = open_tests::went_out(
        runner,
        &owner,
        &json!({"send_id": "start", "prompt": "Say hello from the probe.",
            "plan": open_tests::head_plan(false, false, false),
            "model": {"provider": "probe", "model": "probe"}}),
    )
    .await;
    let status = ended(runner, &owner, &sent["run_id"], 30).await;
    assert_eq!(status["state"], "completed", "{session}: {status}");
    owner
}

fn receipt(vault: &StandIn, credential: &str, token: &str) {
    let mut listing = vault.listing.lock().unwrap();
    let mut body: Value = serde_json::from_str(&listing).unwrap();
    let row = body["result"]["credentials"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|row| row["id"] == credential)
        .unwrap();
    row["account_id"] = json!(ACCOUNT);
    if credential == OPENAI {
        row["categories"] = json!(["llm-provider", "openai-native"]);
    }
    let record_version = row["record_version"].as_u64().unwrap();
    *listing = body.to_string();
    vault.receipts.lock().unwrap().insert(
        credential.to_owned(),
        json!({"result": {
            "account_id": ACCOUNT, "credential_id": credential, "expires_at_ms": 4_000_000_000_000_u64,
            "payload": token.as_bytes(), "record_version": record_version,
        }})
        .to_string(),
    );
}

fn refresh_usage(vault: &StandIn) {
    let mut usage = vault.usage.lock().unwrap();
    let mut body: Value = serde_json::from_str(&usage).unwrap();
    let now = jiff::Timestamp::now();
    let reset = now + jiff::SignedDuration::from_secs(14_400);
    for row in body["result"].as_array_mut().unwrap() {
        if row.get("usage").is_some() {
            row["fetchedAt"] = json!(now.to_string());
        }
        let is_anthropic = row["provider"] == "claude" && row["account"] == ACCOUNT;
        if row["credentialRef"] == OPENAI || is_anthropic {
            row["usage"] = json!({
                "primary": {"usedPercent": 1, "windowMinutes": 300, "resetsAt": reset.to_string()},
                "secondary": {"usedPercent": 1, "windowMinutes": 10080, "resetsAt": reset.to_string()},
            });
        }
    }
    *usage = body.to_string();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs real Pi 1.10.0 (PI_BIN), the Pi sign-in packages (THALAMUS_TEST_PI_AUTH_PACKAGES), Node and python3"]
async fn real_hosted_pi_loads_sealed_sign_in_plugins_and_relays_credentials() {
    let packages = PathBuf::from(std::env::var_os("THALAMUS_TEST_PI_AUTH_PACKAGES").expect(
        "THALAMUS_TEST_PI_AUTH_PACKAGES must name node_modules/@cortexkit with all four Pi sign-in packages",
    ));
    let plugins = [
        "pi-anthropic-auth",
        "pi-openai-auth",
        "pi-claustrum-auth",
        "pi-antigravity-auth",
    ]
    .map(|name| packages.join(name).canonicalize().unwrap());

    let fixture = tempfile::tempdir().unwrap();
    let upstream = fixture.path().join("upstream.py");
    std::fs::write(&upstream, include_str!("sign_in_plugins/upstream.py")).unwrap();
    let mock = Mock::start_script(&upstream);
    // Keep the rig's usual probe model for the session's initial selection. Provider
    // sends go to a different listener, which captures only the authentication headers.
    let rig = rig_with_commit("012345678".into()).await;
    std::fs::remove_file(rig.home.join(".pi/agent/settings.json")).unwrap();
    let agent = prepare_on_demand_agent(&rig);

    let openai_token = {
        use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
        let claims = json!({"https://api.openai.com/auth": {"chatgpt_account_id": ACCOUNT}});
        format!(
            "e30.{}.fixture-not-a-signature",
            URL_SAFE_NO_PAD.encode(claims.to_string())
        )
    };
    let anthropic_token = "anthropic-vault-fixture-token";
    let vault = StandIn::new();
    receipt(&vault, OPENAI, &openai_token);
    receipt(&vault, ANTHROPIC, anthropic_token);
    receipt(&vault, DEEPSEEK, DEEPSEEK_KEY);
    refresh_usage(&vault);
    let relay = Relay::start(&rig.data, vault.clone()).unwrap();
    let mut settings = rig.settings(open_tests::host(&rig.f));
    settings.hosted.plugins = Some(plugins.into());
    settings.vault_relay = Some(HostVault::Relay(relay.hosted()));
    let trace = fixture.path().join("fetch.log");
    let extension = settings
        .hosted
        .loader
        .clone()
        .unwrap_or_else(|| rig.data.join(format!("pi-extension-{}", rig.commit)))
        .join("index.ts");
    let wrapper = fixture.path().join("thalamus");
    std::fs::create_dir(&wrapper).unwrap();
    std::fs::write(
        wrapper.join("loopback-fetch.mjs"),
        include_str!("sign_in_plugins/loopback-fetch.mjs"),
    )
    .unwrap();
    std::fs::write(
        wrapper.join("index.ts"),
        format!(
            "import './loopback-fetch.mjs';\nexport {{ default }} from {};\n",
            json!(extension)
        ),
    )
    .unwrap();
    settings.hosted.loader = Some(wrapper);
    let origin = format!("http://127.0.0.1:{}", mock.1);
    settings.hosted.env.extend([
        ("PI_TEST_UPSTREAM".into(), origin.clone()),
        ("PI_TEST_FETCH_LOG".into(), trace.display().to_string()),
        (
            "CORTEXKIT_OPENAI_AUTH_CODEX_ENDPOINT".into(),
            format!("{origin}/codex/responses"),
        ),
    ]);

    let runner = open_tests::runner(&rig.f);
    let routing = crate::routing::tests::Fake::new();
    runner.set_routing(crate::routing::Relay::new(routing.clone()));
    settings.update = crate::pi_hosted::supervise::drain::Settings::new(
        std::sync::Arc::downgrade(&runner),
        Duration::from_secs(60),
    );
    let hosted = start_with(settings);

    let auth_path = agent.join("auth.json");
    let initial_auth = read_json(&auth_path).unwrap();
    assert!(initial_auth.get("deepseek").is_none());
    launch_on_demand(&rig, &runner, "sign-in-first").await;
    let deepseek_slot = json!({"type": "api_key", "key": "cortexkit-claustrum-auth-v1-deepseek"});
    until(
        "the first on-demand Pi to write its DeepSeek placeholder",
        30,
        &rig.stderr,
        || read_json(&auth_path).is_ok_and(|auth| auth["deepseek"] == deepseek_slot),
    )
    .await;
    let second = launch_on_demand(&rig, &runner, "sign-in-second").await;
    assert_eq!(read_json(&auth_path).unwrap()["deepseek"], deepseek_slot);

    until("the hosted head to attach", 60, &rig.stderr, || {
        open_tests::attached(&rig.f, &rig.session)
    })
    .await;
    let auth: Value = serde_json::from_slice(
        &std::fs::read(agent_folder(&rig.data, "demo").join("auth.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(
        auth["google"],
        json!({"type": "api_key", "key": "antigravity-vault-custody"})
    );
    rig.adopt(&runner, false).await;
    let models = rig.pipe(&runner).available_models().await.unwrap();
    assert!(
        models.iter().any(|model| model["provider"] == "google"
            && model["baseUrl"] == "https://cloudcode-pa.googleapis.com"),
        "Antigravity models not listed: {models:?}"
    );

    let core = rig.core();
    for (owner, provider, id, credential, token, path) in [
        (
            &core,
            "openai-codex",
            "gpt-5.6-luna",
            OPENAI,
            openai_token.as_str(),
            "/codex/responses",
        ),
        (
            &core,
            "anthropic",
            "claude-sonnet-5-5",
            ANTHROPIC,
            anthropic_token,
            "/v1/messages",
        ),
        (
            &second,
            "deepseek",
            "deepseek-fixture",
            DEEPSEEK,
            DEEPSEEK_KEY,
            "/v1/chat/completions",
        ),
    ] {
        let session = runner
            .session(&owner.session_ref().unwrap())
            .unwrap()
            .unwrap();
        let models = open_tests::host(&rig.f)
            .rpc_of(&session.key)
            .unwrap()
            .available_models()
            .await
            .unwrap();
        assert!(
            models
                .iter()
                .any(|model| model["provider"] == provider && model["id"] == id),
            "{provider}/{id} not listed: {models:?}"
        );
        *routing.answer.lock().unwrap() = Ok(json!({"account": {
            "account_id": ACCOUNT, "credential_id": credential,
        }}));
        let prompt = format!("Say hello from {provider}.");
        let sent = open_tests::went_out(
            &runner,
            owner,
            &json!({"send_id": credential,
            "prompt": prompt, "model": {"provider": provider, "model": id}}),
        )
        .await;
        let status = ended(&runner, owner, &sent["run_id"], 30).await;
        let captured = open_tests::captures(mock.1);
        assert!(
            captured.iter().any(|capture| capture["path"] == path
                && capture["authorization"] == format!("Bearer {token}")),
            "{provider} did not forward its vault token to {path}: {status}; captured {captured:?}; vault requests: {:?}; fetch: {}; Pi stderr: {}",
            vault.requests.lock().unwrap(),
            std::fs::read_to_string(&trace).unwrap_or_default(),
            std::fs::read_to_string(&rig.stderr).unwrap_or_default(),
        );
    }
    let reads = vault.sent(Service::Claustrum, "credential.get_scoped");
    for id in [OPENAI, ANTHROPIC, DEEPSEEK] {
        assert!(reads
            .iter()
            .any(|read| read["params"]["credential_id"] == id));
    }
    hosted.shutdown().await;
}
