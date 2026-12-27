use super::*;
use crate::vault_relay::{
    stand_in::{StandIn, ACCOUNT},
    vault::Service,
    HostVault, Relay,
};

mod saved_reset;

use crate::runner::tests_opencode2_real::claude_limit_evidence as claude_limit;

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
    // No consent is seeded. On a Thalamus-hosted Pi, claustrum-auth 0.6 and later take
    // the vault grant as consent when the provider's auth.json slot is empty, so the
    // package must find the test key in the vault listing and write its placeholder.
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

fn auth_packages() -> [PathBuf; 4] {
    let packages = PathBuf::from(std::env::var_os("THALAMUS_TEST_PI_AUTH_PACKAGES").expect(
        "THALAMUS_TEST_PI_AUTH_PACKAGES must name node_modules/@cortexkit with all four Pi sign-in packages",
    ));
    [
        "pi-anthropic-auth",
        "pi-openai-auth",
        "pi-claustrum-auth",
        "pi-antigravity-auth",
    ]
    .map(|name| packages.join(name).canonicalize().unwrap())
}

fn loopback_fetch(rig: &Rig, settings: &mut Settings, folder: &Path, port: u16) -> PathBuf {
    let extension = settings
        .hosted
        .loader
        .clone()
        .unwrap_or_else(|| rig.data.join(format!("pi-extension-{}", rig.commit)))
        .join("index.ts");
    let wrapper = folder.join("thalamus");
    std::fs::create_dir(&wrapper).unwrap();
    let trace = write_loopback_fetch(settings, &wrapper, port);
    std::fs::write(
        wrapper.join("index.ts"),
        format!(
            "import './loopback-fetch.mjs';\nexport {{ default }} from {};\n",
            json!(extension)
        ),
    )
    .unwrap();
    settings.hosted.loader = Some(wrapper);
    trace
}

fn write_loopback_fetch(settings: &mut Settings, folder: &Path, port: u16) -> PathBuf {
    let trace = folder.join("fetch.log");
    std::fs::write(
        folder.join("loopback-fetch.mjs"),
        include_str!("sign_in_plugins/loopback-fetch.mjs"),
    )
    .unwrap();
    let origin = format!("http://127.0.0.1:{port}");
    settings.hosted.env.extend([
        ("PI_TEST_UPSTREAM".into(), origin.clone()),
        ("PI_TEST_FETCH_LOG".into(), trace.display().to_string()),
        (
            "CORTEXKIT_OPENAI_AUTH_CODEX_ENDPOINT".into(),
            format!("{origin}/codex/responses"),
        ),
    ]);
    trace
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs real Pi 1.12.0 (PI_BIN), THALAMUS_TEST_HOLDER_IMAGE and pi-anthropic-auth 2.32.0 in THALAMUS_TEST_PI_AUTH_PACKAGES"]
async fn real_hosted_pi_applies_a_changed_claude_limit_without_restarting() {
    use claude_limit::{publish, Evidence, CONTEXT, FULL_ID, MODEL, OUTPUT_A, OUTPUT_B};

    let packages = std::env::var_os("THALAMUS_TEST_PI_AUTH_PACKAGES")
        .expect("THALAMUS_TEST_PI_AUTH_PACKAGES must name node_modules/@cortexkit");
    let plugin = PathBuf::from(packages)
        .join("pi-anthropic-auth")
        .canonicalize()
        .unwrap();
    let fixture = tempfile::tempdir().unwrap();
    let upstream = fixture.path().join("upstream.py");
    std::fs::write(
        &upstream,
        include_str!("sign_in_plugins/streaming_upstream.py"),
    )
    .unwrap();
    let mock = Mock::start_script(&upstream);
    let rig = rig_with_commit("012345678".into()).await;
    let initial = publish(&rig.data, 42, OUTPUT_A);
    let token = "anthropic-loopback-token";
    let vault = StandIn::new();
    vault.serve_account(ANTHROPIC, token);
    vault.refresh_usage();
    let relay = Relay::start(&rig.data, vault).unwrap();
    let mut settings = rig.settings(open_tests::host(&rig.f));
    settings.hosted.plugins = Some(vec![plugin]);
    settings.vault_relay = Some(HostVault::Relay(relay.hosted()));
    loopback_fetch(&rig, &mut settings, fixture.path(), mock.1);
    let settings = super::host_update_drain::with_model_facts(&rig, settings);
    let compat = settings.compat.clone();
    let config = compat.source.as_ref().unwrap().config.clone();
    let runner = open_tests::runner(&rig.f);
    let routing = crate::routing::tests::Fake::new();
    *routing.answer.lock().unwrap() = Ok(json!({"account": {
        "account_id": ACCOUNT, "credential_id": ANTHROPIC
    }}));
    runner.set_routing(crate::routing::Relay::new(routing));

    let hosted = start_with(settings);
    until("the hosted head to attach", 60, &rig.stderr, || {
        open_tests::attached(&rig.f, &rig.session)
    })
    .await;
    rig.adopt(&runner, false).await;
    let rpc = rig.pipe(&runner);
    let pi = head_holder(&rig.data).host.unwrap().identity;
    let core = rig.core();
    let limits = async || {
        // Ask Pi itself each time: the module's inventory cache could otherwise hide
        // whether Pi calls the sign-in plugin's dynamic getModels hook again.
        let answer = rpc
            .call(
                json!({"type": "get_available_models"}),
                Duration::from_secs(5),
            )
            .await?;
        let model = answer["models"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["provider"] == "anthropic" && row["id"] == MODEL);
        Ok::<_, crate::pi_hosted::rpc::RpcError>(
            model
                .and_then(|row| Some((row["contextWindow"].as_u64()?, row["maxTokens"].as_u64()?))),
        )
    };
    let turn = async |phase: &str| {
        let before = open_tests::captures(mock.1).len();
        let sent = open_tests::went_out(
            &runner,
            &core,
            &json!({"send_id": phase,
            "prompt": "Say hello.", "model": {"provider": "anthropic", "model": MODEL}}),
        )
        .await;
        let status = ended(&runner, &core, &sent["run_id"], 30).await;
        assert_eq!(status["state"], "completed", "{status}");
        let captures = open_tests::captures(mock.1);
        let request = captures[before..]
            .iter()
            .find(|request| {
                request["path"] == "/v1/messages"
                    && request["model"] == MODEL
                    && request["authorization"] == format!("Bearer {token}")
            })
            .expect("the Claude request did not reach the loopback with the stand-in vault token");
        request["max_tokens"].as_u64()
    };

    let mut evidence = Evidence::new("pi", FULL_ID);
    let facts_file = initial.facts.with_file_name("pi-facts.json");
    #[cfg(target_os = "linux")]
    crate::model_facts::assert_process_paths(
        pi.pid,
        &crate::model_facts::server::pi_paths(&initial),
    );
    assert_eq!(
        evidence.facts("before", &facts_file)["models"][FULL_ID]["limit"]["output"],
        OUTPUT_A
    );
    let before = limits().await.unwrap();
    evidence.observed("before", Some(pi.pid), before);
    assert_eq!(before, Some((CONTEXT, OUTPUT_A)));
    let sent = turn("before").await;
    evidence.request("before", sent);
    assert_eq!(sent, Some(OUTPUT_A), "before: Claude request max_tokens");

    claude_limit::refresh(&rig.data, config, &compat).await;
    assert_eq!(
        evidence.facts("after", &facts_file)["models"][FULL_ID]["limit"]["output"],
        OUTPUT_B
    );
    // Asking for the models makes the plugin look at its file again, but Pi 1.12.0 answers
    // from the list it made at its start or at its own last refresh. So the new limit
    // counts for requests at once, and shows in Pi's list only after that refresh.
    let seen = limits().await.unwrap();
    assert!([OUTPUT_A, OUTPUT_B]
        .map(|output| Some((CONTEXT, output)))
        .contains(&seen));
    tokio::time::sleep(Duration::from_secs(2)).await;
    let after = head_holder(&rig.data).host.unwrap().identity;
    evidence.observed("after", Some(after.pid), seen);
    assert_eq!(after, pi, "the hosted Pi restarted");
    let sent = turn("after").await;
    evidence.request("after", sent);
    assert_eq!(head_holder(&rig.data).host.unwrap().identity, pi);
    hosted.shutdown().await;
    assert_eq!(sent, Some(OUTPUT_B), "after: Claude request max_tokens");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs real Pi 1.12.0 (PI_BIN), the Pi sign-in packages (THALAMUS_TEST_PI_AUTH_PACKAGES), Node and python3"]
async fn real_hosted_pi_loads_sealed_sign_in_plugins_and_relays_credentials() {
    let fixture = tempfile::tempdir().unwrap();
    let upstream = fixture.path().join("upstream.py");
    std::fs::write(&upstream, include_str!("sign_in_plugins/upstream.py")).unwrap();
    let mock = Mock::start_script(&upstream);
    // Keep the rig's usual probe model for the session's initial selection. Provider
    // sends go to a different listener, which captures only the authentication headers.
    let rig = rig_with_commit("012345678".into()).await;
    std::fs::remove_file(rig.home.join(".pi/agent/settings.json")).unwrap();
    let agent = prepare_on_demand_agent(&rig);

    let openai_token = StandIn::chatgpt_token();
    let anthropic_token = "anthropic-vault-fixture-token";
    let vault = StandIn::new();
    vault.serve_account(OPENAI, &openai_token);
    vault.serve_account(ANTHROPIC, anthropic_token);
    vault.serve_account(DEEPSEEK, DEEPSEEK_KEY);
    vault.refresh_usage();
    let relay = Relay::start(&rig.data, vault.clone()).unwrap();
    let mut settings = rig.settings(open_tests::host(&rig.f));
    settings.hosted.plugins = Some(auth_packages().into());
    settings.vault_relay = Some(HostVault::Relay(relay.hosted()));
    let trace = loopback_fetch(&rig, &mut settings, fixture.path(), mock.1);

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
            "openai",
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
            crate::runner::pi_model::available(&models, provider, id).is_some(),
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
                && capture["model"] == id
                && capture["authorization"] == format!("Bearer {token}")),
            "{provider} did not forward its vault token to {path}: {status}; captured {captured:?}; vault requests: {:?}; fetch: {}; Pi stderr: {}",
            vault.requests.lock().unwrap(),
            std::fs::read_to_string(&trace).unwrap_or_default(),
            std::fs::read_to_string(&rig.stderr).unwrap_or_default(),
        );
    }

    // The first send to a fresh session selects the ChatGPT model at launch, not via
    // the already attached head's command pipe or inventory.
    let mut on_demand = crate::runner::stand_in::owner();
    on_demand.identity.harness = "pi".into();
    on_demand.identity.session = "sign-in-chatgpt".into();
    on_demand.set_folder(rig.data.parent().unwrap().join("work"));
    *routing.answer.lock().unwrap() = Ok(json!({"account": {
        "account_id": ACCOUNT, "credential_id": OPENAI,
    }}));
    let sent = open_tests::went_out(
        &runner,
        &on_demand,
        &json!({
            "send_id": "start", "prompt": "Say hello from the on-demand ChatGPT model.",
            "plan": open_tests::head_plan(false, false, false),
            "model": {"provider": "openai", "model": "gpt-6.3-astra"}
        }),
    )
    .await;
    let status = ended(&runner, &on_demand, &sent["run_id"], 30).await;
    assert!(
        open_tests::captures(mock.1).iter().any(|capture| {
            capture["path"] == "/codex/responses"
                && capture["model"] == "gpt-6.3-astra"
                && capture["authorization"] == format!("Bearer {openai_token}")
        }),
        "the fresh on-demand session did not reach ChatGPT: {status}"
    );
    assert!(routing
        .account_requests()
        .iter()
        .any(|ask| { ask["provider"] == "anthropic" && ask["model"] == "claude-sonnet-5-5" }));
    let reads = vault.sent(Service::Claustrum, "credential.get_scoped");
    for id in [OPENAI, ANTHROPIC, DEEPSEEK] {
        assert!(reads
            .iter()
            .any(|read| read["params"]["credential_id"] == id));
    }
    hosted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs real Pi 1.12.0 (PI_BIN), the Pi sign-in packages (THALAMUS_TEST_PI_AUTH_PACKAGES), Node and python3"]
async fn real_hosted_pi_serves_lists_the_catalog_without_an_attached_head() {
    use subc_protocol::{Flags, Frame, FrameType, Priority};

    let rig = rig_with_commit("012345678".into()).await;
    std::fs::remove_file(rig.home.join(".pi/agent/settings.json")).unwrap();
    std::fs::remove_file(rig.data.join("hosted-heads/demo.json")).unwrap();
    let vault = StandIn::new();
    const GOOGLE: &str = "antigravity:google";
    {
        let mut listing = vault.listing.lock().unwrap();
        let mut body: Value = serde_json::from_str(&listing).unwrap();
        body["result"]["credentials"]
            .as_array_mut()
            .unwrap()
            .retain(|row| {
                row["id"]
                    .as_str()
                    .is_some_and(|id| [ANTHROPIC, OPENAI, GOOGLE, DEEPSEEK].contains(&id))
            });
        *listing = body.to_string();
    }
    for (id, placeholder) in [
        (ANTHROPIC, "anthropic-vault-fixture-token"),
        (OPENAI, "openai-vault-fixture-token"),
        (GOOGLE, "antigravity-vault-fixture-token"),
        (DEEPSEEK, DEEPSEEK_KEY),
    ] {
        vault.serve_account(id, placeholder);
    }
    vault.refresh_usage();
    let relay = Relay::start(&rig.data, vault.clone()).unwrap();
    let runner = open_tests::runner(&rig.f);
    let mut settings = rig.settings(open_tests::host(&rig.f));
    settings.hosted.plugins = Some(auth_packages().into());
    settings.vault_relay = Some(HostVault::Relay(relay.hosted()));
    let fetch = tempfile::tempdir().unwrap();
    // The catalog doesn't run the session loader. Install the offline transport
    // separately so this fixture can't reach a provider during sign-in startup.
    write_loopback_fetch(&mut settings, fetch.path(), rig.mock.1);
    settings.hosted.env.insert(
        "NODE_OPTIONS".into(),
        format!(
            "--import=\"{}\"",
            fetch.path().join("loopback-fetch.mjs").display()
        ),
    );
    let start = tokio::time::Instant::now();
    let hosted =
        crate::pi_hosted::supervise::start_with_catalog(settings, Some(runner.serves.clone()));

    let request = br#"{"method":"role.describe","params":{"serves":true}}"#;
    let frame = Frame::build(
        FrameType::Request,
        Flags::new(false, Priority::Passive, false),
        7,
        1,
        99,
        request.to_vec(),
    )
    .unwrap();
    let mut unbound = crate::runner::stand_in::owner();
    unbound.identity.harness.clear();
    unbound.identity.session.clear();
    let mut pi = unbound.clone();
    pi.identity.harness = "pi".into();
    pi.identity.session = "serves-fixture".into();

    let described = tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let raw = runner.dispatch(&unbound, request).await.unwrap();
            let answer: Value = serde_json::from_str(&raw).unwrap();
            if answer["serves"]["harnesses"]["pi"]
                .as_array()
                .is_some_and(|roster| roster.len() > 1)
            {
                break (raw, answer);
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    let elapsed = start.elapsed();
    hosted.shutdown().await;

    let (raw, answer) = described.expect("Pi must list the installed sign-ins through the relay");
    assert!(!open_tests::attached(&rig.f, &rig.session));
    assert!(
        !rig.data.join("pi.catalog").exists(),
        "the probe's holder, keeper and Pi must be gone before publication"
    );
    assert!(!vault
        .sent(Service::Claustrum, "credential.list_scoped")
        .is_empty());
    let serves = &answer["serves"];
    let roster = serves["harnesses"]["pi"].as_array().unwrap();
    // DeepSeek has a vault key and an empty auth.json slot and no seeded consent. On a
    // Thalamus-hosted Pi, claustrum-auth 0.6 and later take the vault grant as consent
    // for an empty slot, so Pi can run DeepSeek requests without a person's step.
    assert_eq!(
        roster
            .iter()
            .map(|entry| entry["provider"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["anthropic", "deepseek", "google", "openai"],
        "{roster:?}"
    );
    let claude = roster[0]["models"]
        .as_array()
        .expect("the Anthropic subscription must use Pi's inventory");
    assert!(claude.contains(&json!("claude-sonnet-5-5")));
    assert!(claude
        .windows(2)
        .all(|pair| pair[0].as_str().unwrap() < pair[1].as_str().unwrap()));
    assert!(!claude.contains(&json!("deepseek-v4-pro")));
    // This test seeds no models.json, so DeepSeek's models are Pi's own catalog entries.
    assert!(roster[1]["models"]
        .as_array()
        .unwrap()
        .contains(&json!("deepseek-v4-pro")));
    assert!(roster[2]["models"]
        .as_array()
        .unwrap()
        .contains(&json!("antigravity-gemini-4-carbon")));
    assert!(roster[3]["models"]
        .as_array()
        .unwrap()
        .contains(&json!("gpt-5.6-luna")));
    println!("Pi catalog published after holder stop in {elapsed:?}");

    let pi_raw = runner.dispatch(&pi, request).await.unwrap();
    let pi_answer: Value = serde_json::from_str(&pi_raw).unwrap();
    assert_eq!(&pi_answer["serves"], serves);
    if let Some(output) = std::env::var_os("THALAMUS_RECORD_PI_SERVES") {
        let output = PathBuf::from(output);
        for (file, raw) in [("harness-less.reply.json", raw), ("pi.reply.json", pi_raw)] {
            std::fs::write(
                output.join(file),
                crate::wire::runner_reply(&frame, &raw).unwrap().body,
            )
            .unwrap();
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs real Pi 1.12.0 (PI_BIN), Node and python3; no credentials or network"]
async fn real_hosted_pi_catalog_probe_stops_while_models_are_pending() {
    let rig = rig_with_commit("012345678".into()).await;
    std::fs::remove_file(rig.data.join("hosted-heads/demo.json")).unwrap();
    let root = tempfile::tempdir().unwrap();
    let extension = root.path().join("fixture");
    std::fs::create_dir(&extension).unwrap();
    std::fs::write(
        extension.join("package.json"),
        json!({
            "name": "fixture", "type": "module", "pi": {"extensions": ["./activation.mjs"]}
        })
        .to_string(),
    )
    .unwrap();
    std::fs::write(
        extension.join("activation.mjs"),
        include_str!("../../supervise/catalog/activation.mjs"),
    )
    .unwrap();
    let runner = open_tests::runner(&rig.f);
    let mut settings = rig.settings(open_tests::host(&rig.f));
    settings.hosted.plugins = Some(vec![extension]);
    settings.hosted.env.insert(
        "PI_CATALOG_FIXTURE".into(),
        root.path().display().to_string(),
    );

    let hosted =
        crate::pi_hosted::supervise::start_with_catalog(settings, Some(runner.serves.clone()));
    until("the probe's pending notice", 5, &rig.stderr, || {
        root.path().join("pending").exists()
    })
    .await;
    let probe = rig.data.join("pi.catalog");
    assert!(probe.exists());
    // The test never opens the discovery gate. Halt must interrupt the inventory read
    // but still wait for the probe, keeper and holder to be gone before cleaning up.
    tokio::time::timeout(Duration::from_secs(8), hosted.shutdown())
        .await
        .expect("halt must not wait for the pending model read's deadline");
    assert!(
        !probe.exists(),
        "one-shot probe must be proven gone on halt"
    );
}

const GEMINI: &str = "apikey:google";
const GEMINI_KEY: &str = "gemini-vault-fixture-key";
const GEMINI_MODEL: &str = "gemini-platform-fixture";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs real Pi 1.12.0 (PI_BIN), Node and python3"]
async fn real_hosted_pi_paid_platform_serves_lists_the_exact_catalog_models() {
    let rig = rig_with_commit("012345678".into()).await;
    std::fs::remove_file(rig.home.join(".pi/agent/settings.json")).unwrap();
    std::fs::remove_file(rig.data.join("hosted-heads/demo.json")).unwrap();
    let agent = crate::pi_hosted::sessions::prepare_agent(&rig.data, None).unwrap();
    let mut models = probe_models(rig.mock.1);
    let template = models["providers"]["probe"].clone();
    for (provider, api, extra) in [
        ("openai-platform", "openai-responses", "openai-fixture"),
        (
            "anthropic-platform",
            "anthropic-messages",
            "anthropic-fixture",
        ),
    ] {
        let mut entry = template.clone();
        entry["api"] = json!(api);
        entry["models"].as_array_mut().unwrap().truncate(2);
        for (index, id) in ["shared-fixture", extra].into_iter().enumerate() {
            entry["models"][index]["id"] = json!(id);
            entry["models"][index]["name"] = json!(id);
        }
        models["providers"][provider] = entry;
    }
    std::fs::write(agent.join("models.json"), models.to_string()).unwrap();

    let runner = open_tests::runner(&rig.f);
    let mut settings = rig.settings(open_tests::host(&rig.f));
    // No sign-in plugins are needed for models.json.
    settings.hosted.plugins = Some(vec![]);
    let hosted =
        crate::pi_hosted::supervise::start_with_catalog(settings, Some(runner.serves.clone()));
    let mut unbound = crate::runner::stand_in::owner();
    unbound.identity.harness.clear();
    unbound.identity.session.clear();
    let request = br#"{"method":"role.describe","params":{"serves":true}}"#;
    let described = tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let raw = runner.dispatch(&unbound, request).await.unwrap();
            let answer: Value = serde_json::from_str(&raw).unwrap();
            if answer["serves"]["harnesses"]["pi"]
                .as_array()
                .is_some_and(|entries| entries.iter().any(|entry| entry["provider"] == "probe"))
            {
                break (raw, answer);
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    hosted.shutdown().await;
    let (raw, answer) = described.unwrap_or_else(|_| {
        panic!(
            "Pi must publish its paid model catalog; Pi stderr: {}",
            std::fs::read_to_string(&rig.stderr).unwrap_or_default()
        );
    });
    let subscription = &answer["serves"]["harnesses"]["pi"][0]["models"];
    let ids = subscription
        .as_array()
        .expect("Pi must list exact subscription models");
    assert!(ids.contains(&json!("claude-sonnet-5-5")));
    assert!(!ids.contains(&json!("anthropic-fixture")));
    assert!(ids.contains(&json!("claude-opus-5-6")));
    assert!(ids.contains(&json!("claude-sonnet-5-6")));
    assert_eq!(
        answer["serves"]["harnesses"]["pi"],
        json!([
            {"provider":"anthropic", "models":ids},
            {"provider":"anthropic-platform", "models":["anthropic-fixture", "shared-fixture"]},
            {"provider":"openai-platform", "models":["openai-fixture", "shared-fixture"]},
            {"provider":"probe", "models":["probe", "probe-alt", "probe-think"]},
        ])
    );
    if std::env::var_os("THALAMUS_RECORD_PLATFORM_SERVES").is_some() {
        println!("PLATFORM_SERVES_PI {raw}");
    }
}

/// claustrum-auth's Pi package, or with `THALAMUS_TEST_PI_GOOGLE_PLATFORM_PACKAGE` unset a
/// stand-in that registers `google-platform` with one Gemini API model and the fixture key,
/// placed under `folder`.
fn google_platform_package(folder: &Path) -> PathBuf {
    if let Some(package) = std::env::var_os("THALAMUS_TEST_PI_GOOGLE_PLATFORM_PACKAGE") {
        return PathBuf::from(package).canonicalize().unwrap();
    }
    let package = folder.join("node_modules/@cortexkit/pi-claustrum-auth");
    std::fs::create_dir_all(&package).unwrap();
    std::fs::write(
        package.join("package.json"),
        json!({"name": "@cortexkit/pi-claustrum-auth", "type": "module",
            "pi": {"extensions": ["./index.js"]}})
        .to_string(),
    )
    .unwrap();
    let models = json!([{"id": GEMINI_MODEL, "name": "Gemini fixture", "reasoning": false,
        "input": ["text"], "cost": {"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0},
        "contextWindow": 32768, "maxTokens": 1024}]);
    std::fs::write(
        package.join("index.js"),
        format!(
            r#"export default function googlePlatformStandIn(pi) {{
  pi.registerProvider("google-platform", {{
    baseUrl: "https://generativelanguage.googleapis.com/v1beta",
    api: "google-generative-ai",
    apiKey: {key},
    models: {models},
  }});
}}
"#,
            key = json!(GEMINI_KEY),
        ),
    )
    .unwrap();
    package.canonicalize().unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs real Pi 1.12.0 (PI_BIN), Node and python3; a stand-in google-platform package unless THALAMUS_TEST_PI_GOOGLE_PLATFORM_PACKAGE names claustrum-auth's Pi package"]
async fn real_hosted_pi_runs_google_models_on_claustrums_google_platform_provider() {
    use subc_protocol::{Flags, Frame, FrameType, Priority};

    let model = std::env::var("THALAMUS_TEST_GOOGLE_PLATFORM_MODEL")
        .unwrap_or_else(|_| GEMINI_MODEL.into());
    let fixture = tempfile::tempdir().unwrap();
    let upstream = fixture.path().join("upstream.py");
    std::fs::write(&upstream, include_str!("sign_in_plugins/upstream.py")).unwrap();
    let mock = Mock::start_script(&upstream);
    let rig = rig_with_commit("012345678".into()).await;
    std::fs::remove_file(rig.home.join(".pi/agent/settings.json")).unwrap();
    // No consent is seeded: the head's auth.json has no google or google-platform entry,
    // and on a Thalamus-hosted Pi claustrum-auth 0.6 and later take the vault grant as
    // consent for an empty slot. The package still has to find the key in its vault share.

    let vault = StandIn::new();
    vault.serve_account(GEMINI, GEMINI_KEY);
    let relay = Relay::start(&rig.data, vault.clone()).unwrap();
    let runner = open_tests::runner(&rig.f);
    let routing = crate::routing::tests::Fake::new();
    runner.set_routing(crate::routing::Relay::new(routing.clone()));
    *routing.answer.lock().unwrap() = Ok(json!({"account": {
        "account_id": ACCOUNT, "credential_id": GEMINI,
    }}));
    let mut settings = rig.settings(open_tests::host(&rig.f));
    settings.hosted.plugins = Some(vec![google_platform_package(fixture.path())]);
    settings.vault_relay = Some(HostVault::Relay(relay.hosted()));
    let trace = loopback_fetch(&rig, &mut settings, fixture.path(), mock.1);
    let hosted =
        crate::pi_hosted::supervise::start_with_catalog(settings, Some(runner.serves.clone()));
    until("the hosted head to attach", 60, &rig.stderr, || {
        open_tests::attached(&rig.f, &rig.session)
    })
    .await;
    rig.adopt(&runner, false).await;

    // The serves list names the fleet provider only.
    let request = br#"{"method":"role.describe","params":{"serves":true}}"#;
    let mut unbound = crate::runner::stand_in::owner();
    unbound.identity.harness.clear();
    unbound.identity.session.clear();
    let listed = |answer: &Value| {
        answer["serves"]["harnesses"]["pi"]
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
    let described = tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let raw = runner.dispatch(&unbound, request).await.unwrap();
            let answer: Value = serde_json::from_str(&raw).unwrap();
            if listed(&answer) {
                break (raw, answer);
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    let Ok((raw, answer)) = described else {
        hosted.shutdown().await;
        panic!(
            "Pi must list the google-platform model under google; Pi stderr: {}",
            std::fs::read_to_string(&rig.stderr).unwrap_or_default()
        );
    };
    let roster = answer["serves"]["harnesses"]["pi"].as_array().unwrap();
    assert!(
        roster
            .iter()
            .all(|entry| entry["provider"] != "google-platform"),
        "{roster:?}"
    );
    let core = rig.core();
    let pi_raw = runner.dispatch(&core, request).await.unwrap();

    // Pi lists the model under google-platform alone, so the fleet model selects it there.
    let models = rig.pipe(&runner).available_models().await.unwrap();
    assert_eq!(
        crate::runner::pi_model::available(&models, "google", &model)
            .map(|found| found["provider"].clone()),
        Some(json!("google-platform")),
        "{models:?}"
    );
    let sent = open_tests::went_out(
        &runner,
        &core,
        &json!({"send_id": GEMINI, "prompt": "Say hello from Gemini.",
            "model": {"provider": "google", "model": model}}),
    )
    .await;
    let status = ended(&runner, &core, &sent["run_id"], 30).await;
    let captured = open_tests::captures(mock.1);
    let reached = captured.iter().any(|capture| {
        capture["path"]
            .as_str()
            .is_some_and(|path| path.contains(&format!("/models/{model}:")))
            && capture["goog_api_key"] == GEMINI_KEY
    });
    assert_eq!(
        rig.pipe(&runner).model(),
        Some(("google-platform".to_owned(), model.clone())),
        "run: {status}"
    );
    hosted.shutdown().await;
    assert!(
        reached,
        "the Gemini request did not reach the google-platform provider: {status}; captured {captured:?}; fetch: {}; Pi stderr: {}",
        std::fs::read_to_string(&trace).unwrap_or_default(),
        std::fs::read_to_string(&rig.stderr).unwrap_or_default(),
    );
    // Routing hears only the fleet provider.
    assert!(
        routing
            .account_requests()
            .iter()
            .all(|ask| ask["provider"] != "google-platform"),
        "{:?}",
        routing.account_requests()
    );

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
        let output = PathBuf::from(output);
        for (file, raw) in [
            ("harness-less.pi.reply.json", raw),
            ("pi.reply.json", pi_raw),
        ] {
            std::fs::write(
                output.join(file),
                crate::wire::runner_reply(&frame, &raw).unwrap().body,
            )
            .unwrap();
        }
    }
}

const PLAIN_KEY: &str = "plain-fixture-key";

/// Loads the hosted extension with `loopback-fetch.mjs`. With `check` false the extension
/// is loaded as if the module had named no trust file, so only a sign-in plugin's own check
/// can refuse a request.
fn withdrawal_loader(settings: &Settings, check: bool) {
    let wrapper = settings.hosted.loader.clone().unwrap();
    if check {
        return;
    }
    let file = wrapper.join("index.ts");
    let written = std::fs::read_to_string(&file).unwrap();
    let extension = written.split(" from ").nth(1).unwrap().trim_end();
    assert!(extension.ends_with("index.ts\";"), "{written}");
    std::fs::write(
        &file,
        format!(
            "import './loopback-fetch.mjs';\nimport extension from {extension}\n\
             const NAME = 'CORTEXKIT_MODEL_FACTS_TRUST';\n\
             export default async (pi) => {{\n  const path = process.env[NAME];\n  \
             if (!path) throw new Error('no trust file was named');\n  delete process.env[NAME];\n  \
             try {{ return await extension(pi); }} finally {{ process.env[NAME] = path; }}\n}};\n"
        ),
    )
    .unwrap();
}

/// Sends once the Pi just started lists the model: its sign-in plugins register theirs after
/// it attaches. A failure names the models Pi lists.
async fn sent_once_listed(
    rig: &Rig,
    runner: &crate::runner::Runner,
    core: &crate::runner::Binding,
    send: &Value,
) -> Value {
    let began = std::time::Instant::now();
    loop {
        let refusal = match open_tests::call_as(runner, core, "session.send", send.clone()).await {
            Ok(reply) if reply["state"] != "pending" => return reply,
            Ok(reply) => reply.to_string(),
            Err(refusal) => format!("{refusal:?}"),
        };
        if began.elapsed() > Duration::from_secs(40) {
            let names = |models: &[Value]| {
                models
                    .iter()
                    .map(|row| format!("{}/{}", row["provider"], row["id"]))
                    .collect::<Vec<_>>()
            };
            let rpc = rig.pipe(runner);
            let kept = rpc.available_models().await.map(|models| names(&models));
            let fresh = rpc
                .call(
                    json!({"type": "get_available_models"}),
                    Duration::from_secs(10),
                )
                .await
                .map(|answer| names(answer["models"].as_array().unwrap()));
            panic!("{send} never went out: {refusal}; kept {kept:?}; Pi lists {fresh:?}");
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// A withdrawal while a reply streams: the reply finishes, and the next request of the same
/// turn is refused before anything is sent, for each sign-in plugin and for a provider none
/// of them serves. A second send is refused too, and requests go out again once the catalog
/// is trusted under a new id.
async fn withdrawal_stops_sends(check: bool) {
    use super::host_update_drain::{identity, with_model_facts};
    use crate::catalog_trust::tests::{recover, verified, withdrawn, write_trust};
    use crate::model_facts::publish_trusted_version;

    let fixture = tempfile::tempdir().unwrap();
    let upstream = fixture.path().join("upstream.py");
    std::fs::write(
        &upstream,
        include_str!("sign_in_plugins/streaming_upstream.py"),
    )
    .unwrap();
    let mock = Mock::start_script(&upstream);
    let rig = rig_with_commit("012345678".into()).await;
    std::fs::remove_file(rig.home.join(".pi/agent/settings.json")).unwrap();
    let mut models = probe_models(rig.mock.1);
    let model = |id: &str| {
        json!({"id": id, "name": id, "input": ["text"], "contextWindow": 32768,
            "maxTokens": 1024, "reasoning": false})
    };
    models["providers"]["deepseek"] = json!({"baseUrl": "https://api.deepseek.com/v1",
        "api": "openai-completions", "models": [model("deepseek-fixture")]});
    models["providers"]["plain"] = json!({"baseUrl": format!("http://127.0.0.1:{}/v1", mock.1),
        "api": "openai-completions", "apiKey": PLAIN_KEY, "models": [model("plain-fixture")]});
    std::fs::write(
        agent_folder(&rig.data, "demo").join("models.json"),
        models.to_string(),
    )
    .unwrap();

    let openai_token = StandIn::chatgpt_token();
    let vault = StandIn::new();
    vault.serve_account(OPENAI, &openai_token);
    vault.serve_account(ANTHROPIC, "anthropic-vault-fixture-token");
    vault.serve_account(DEEPSEEK, DEEPSEEK_KEY);
    vault.refresh_usage();
    let relay = Relay::start(&rig.data, vault.clone()).unwrap();

    let mut period = 0_u8;
    let mut next_id = || {
        period += 1;
        format!("{period:02x}").repeat(16)
    };
    let first = next_id();
    publish_trusted_version(&rig.data, 42, true, Some(&first));
    write_trust(&rig.data, &verified(&first));
    let mut settings = rig.settings(open_tests::host(&rig.f));
    settings.hosted.plugins = Some(auth_packages().into());
    settings.vault_relay = Some(HostVault::Relay(relay.hosted()));
    let trace = loopback_fetch(&rig, &mut settings, fixture.path(), mock.1);
    withdrawal_loader(&settings, check);
    let settings = with_model_facts(&rig, settings);
    let (compat, config) = (
        settings.compat.clone(),
        settings.compat.source.as_ref().unwrap().config.clone(),
    );
    open_tests::host(&rig.f)
        .catalog_trust
        .set_launches(compat.clone());
    let runner = open_tests::runner(&rig.f);
    let routing = crate::routing::tests::Fake::new();
    runner.set_routing(crate::routing::Relay::new(routing.clone()));
    let hosted = start_with(settings);
    until("the hosted head to attach", 60, &rig.stderr, || {
        open_tests::attached(&rig.f, &rig.session)
    })
    .await;
    rig.adopt(&runner, false).await;
    let core = rig.core();
    let diagnosis = || {
        format!(
            "captured {:?}; fetch: {}; Pi stderr: {}",
            open_tests::captures(mock.1),
            std::fs::read_to_string(&trace).unwrap_or_default(),
            std::fs::read_to_string(&rig.stderr).unwrap_or_default(),
        )
    };

    for (provider, id, credential) in [
        ("anthropic", "claude-sonnet-5-5", ANTHROPIC),
        ("openai", "gpt-example", OPENAI),
        ("deepseek", "deepseek-fixture", DEEPSEEK),
        ("plain", "plain-fixture", ""),
    ] {
        if provider == "plain" && !check {
            // Only the extension covers a provider that no sign-in plugin serves.
            continue;
        }
        *routing.answer.lock().unwrap() = Ok(json!({"account": {
            "account_id": ACCOUNT, "credential_id": credential,
        }}));
        let send = |name: &str, prompt: &str| {
            json!({"send_id": format!("{provider}-{name}"), "prompt": prompt,
                "model": {"provider": provider, "model": id}})
        };
        let before = open_tests::captures(mock.1).len();
        let sent = sent_once_listed(&rig, &runner, &core, &send("cut", "HOLD this reply.")).await;
        until("the held request", 30, &rig.stderr, || {
            open_tests::captures(mock.1).len() > before
        })
        .await;
        let pi = identity(&rig, "demo").unwrap();

        write_trust(&rig.data, &withdrawn());
        // A plugin reuses the trust file it read for one second.
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        open_tests::release_held_reply(mock.1);
        let status = ended(&runner, &core, &sent["run_id"], 60).await;
        eprintln!("{provider} check={check} ended: {status}");
        // Long enough to see a retry go out.
        tokio::time::sleep(Duration::from_secs(8)).await;
        assert_eq!(
            open_tests::captures(mock.1).len(),
            before + 1,
            "{provider} sent a request under a withdrawn catalog: {status}; {}",
            diagnosis()
        );
        assert_ne!(status["state"], "completed", "{provider}: {status}");
        let refused = open_tests::call_as(
            &runner,
            &core,
            "session.send",
            send("while-withdrawn", "Hello."),
        )
        .await
        .unwrap_err();
        assert_eq!(refused.code, "catalog_withdrawn", "{refused:?}");

        let fresh = next_id();
        recover(
            &rig.data,
            &compat,
            config.clone(),
            42 + i64::from(fresh.as_bytes()[1] - b'0'),
            &fresh,
        );
        until("a new Pi to attach", 120, &rig.stderr, || {
            identity(&rig, "demo").is_some_and(|next| next != pi)
                && open_tests::attached(&rig.f, &rig.session)
        })
        .await;
        let sent = sent_once_listed(&rig, &runner, &core, &send("after", "Say done.")).await;
        let status = ended(&runner, &core, &sent["run_id"], 60).await;
        assert_eq!(
            status["state"],
            "completed",
            "{provider}: {status}; {}",
            diagnosis()
        );
        assert_eq!(open_tests::captures(mock.1).len(), before + 2, "{provider}");
    }
    let log = std::fs::read_to_string(&trace).unwrap_or_default();
    eprintln!("fetches: {log}");
    hosted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs real Pi 1.12.0 (PI_BIN), the Pi sign-in packages with the catalog check (THALAMUS_TEST_PI_AUTH_PACKAGES), THALAMUS_TEST_HOLDER_IMAGE, Node and python3"]
async fn real_hosted_pi_sends_nothing_after_its_model_catalog_is_withdrawn() {
    withdrawal_stops_sends(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs real Pi 1.12.0 (PI_BIN), the Pi sign-in packages with the catalog check (THALAMUS_TEST_PI_AUTH_PACKAGES), THALAMUS_TEST_HOLDER_IMAGE, Node and python3"]
async fn real_hosted_pi_sign_in_plugins_refuse_a_withdrawn_catalog_themselves() {
    withdrawal_stops_sends(false).await;
}
