//! The real ChatGPT sign-in plugin in a real hosted Pi whose account meets its five-hour
//! limit in the middle of a turn. The turn waits while routing says that a saved reset is
//! being used and then goes on by itself; with no account from routing it ends on the
//! limit. ChatGPT, routing and the vault are stand-ins
//! ([`crate::runner::test_saved_reset_real`]).

use super::*;
use crate::runner::test_saved_reset_real::{Chat, Turn, PRELUDE, PROMPT};

const MODEL: &str = "gpt-5.6-luna";

/// `transport` is Pi's setting of that name; without it Pi uses a WebSocket.
async fn signed_in(chat: &Chat, folder: &Path, transport: Option<&str>) -> (Rig, Relay, Settings) {
    let rig = rig_with_commit("012345678".into()).await;
    std::fs::remove_file(rig.home.join(".pi/agent/settings.json")).unwrap();
    if let Some(transport) = transport {
        let file = agent_folder(&rig.data, "demo").join("settings.json");
        let mut agent = read_json(&file).unwrap();
        agent["transport"] = json!(transport);
        std::fs::write(file, agent.to_string()).unwrap();
    }
    let vault = StandIn::new();
    Chat::sign_in(&vault);
    let relay = Relay::start(&rig.data, vault.clone()).unwrap();
    let mut settings = rig.settings(open_tests::host(&rig.f));
    let [_, openai, ..] = auth_packages();
    settings.hosted.plugins = Some(vec![openai]);
    settings.vault_relay = Some(HostVault::Relay(relay.hosted()));
    loopback_fetch(&rig, &mut settings, folder, chat.port);
    // The same module, which also writes down the plugin's account questions.
    std::fs::write(folder.join("thalamus/loopback-fetch.mjs"), PRELUDE).unwrap();
    let state = folder.join("sign-in-state");
    std::fs::create_dir(&state).unwrap();
    let options = state.join("settings.jsonc");
    std::fs::write(&options, r#"{"schema_version": 1, "log_level": "debug"}"#).unwrap();
    settings.hosted.env.extend(chat.environment());
    settings.hosted.env.extend(
        [
            ("PI_OPENAI_AUTH_SETTINGS_FILE", options),
            ("PI_OPENAI_AUTH_FILE", state.join("openai-auth.json")),
            ("PI_OPENAI_AUTH_STATE_FILE", state.join("state.json")),
        ]
        .map(|(name, value)| (name.to_owned(), value.display().to_string())),
    );
    let runner = open_tests::runner(&rig.f);
    runner.set_routing(crate::routing::Relay::new(chat.routing.clone()));
    (rig, relay, settings)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs real Pi (PI_BIN), Node, python3 and THALAMUS_TEST_PI_AUTH_PACKAGES"]
async fn real_hosted_pi_chatgpt_priority_changes_take_the_new_view() {
    let folder = tempfile::tempdir().unwrap();
    let chat = Chat::for_priority(folder.path());
    let (rig, _relay, settings) = signed_in(&chat, folder.path(), None).await;
    let runner = open_tests::runner(&rig.f);
    let mc = std::sync::Arc::new(crate::runner::test_providers::Mc::default());
    crate::runner::test_providers::attach_to_runner(&runner, &open_tests::store(&rig.f), &mc);
    let plan = open_tests::head_plan(true, false, false);
    open_tests::set_attach_plan(&rig.f, plan.clone());
    let hosted = start_with(settings);
    until("the hosted head to attach", 60, &rig.stderr, || {
        open_tests::attached(&rig.f, &rig.session)
    })
    .await;
    rig.adopt_plan(&runner, plan.clone()).await;
    chat.check_priority(&runner, &rig.core(), &mc, MODEL, plan, true)
        .await;
    hosted.shutdown().await;
}

async fn turn_on(chat: &Chat, folder: &Path, label: &str, transport: Option<&str>) -> Turn {
    let (rig, _relay, settings) = signed_in(chat, folder, transport).await;
    let runner = open_tests::runner(&rig.f);
    let state = folder.join("sign-in-state");
    let hosted = start_with(settings);
    until("the hosted head to attach", 60, &rig.stderr, || {
        open_tests::attached(&rig.f, &rig.session)
    })
    .await;
    rig.adopt(&runner, false).await;

    let core = rig.core();
    let send = json!({"send_id": "saved-reset", "prompt": PROMPT,
        "model": {"provider": "openai", "model": MODEL}});
    let sent = sent_once_listed(&rig, &runner, &core, &send).await;
    let call = async |method: &str, params: Value| {
        open_tests::call_as(&runner, &core, method, params)
            .await
            .unwrap_or_else(|refusal| panic!("{method} refused: {refusal:?}"))
    };
    let statuses =
        Turn::follow(async || call("run.status", json!({"run_id": sent["run_id"]})).await).await;
    // Long enough to see a late retry or a second turn.
    tokio::time::sleep(Duration::from_secs(5)).await;
    let history = call("session.history", json!({"limit": 20, "form": "display"})).await;
    let turn = Turn {
        statuses,
        rows: Turn::rows(&history),
    };
    let calls = open_tests::provider(&rig.f)
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, body)| body["name"] == "bash")
        .count();
    chat.keep_evidence(label, &state.join("pi-openai-auth.log"), &turn);
    hosted.shutdown().await;
    assert_eq!(calls, 1, "the turn's tool call must run once");
    turn
}

/// Over the WebSocket, Pi's default. `pi-openai-auth` 1.32.0 and older fail here: ChatGPT
/// gives the usage limit there in an event of type `error`, and they look for it only in
/// `response.failed`. They report no limit and ask for no account, and the turn ends at once
/// with the provider's error.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs real Pi 1.12.0 (PI_BIN), the Pi sign-in packages with pi-openai-auth 1.32.1 or later (THALAMUS_TEST_PI_AUTH_PACKAGES), Node and python3"]
async fn real_hosted_pi_chatgpt_turn_waits_for_a_saved_reset_and_goes_on() {
    let folder = tempfile::tempdir().unwrap();
    let chat = Chat::whose_reset_opens_the_account(folder.path());
    let turn = turn_on(&chat, folder.path(), "pi-reset", None).await;
    chat.check_the_turn_went_on(&turn, "websocket");
}

/// The counter-check over the WebSocket: a turn that must not wait doesn't.
/// `pi-openai-auth` 1.32.0 and older fail here for the same reason.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs real Pi 1.12.0 (PI_BIN), the Pi sign-in packages with pi-openai-auth 1.32.1 or later (THALAMUS_TEST_PI_AUTH_PACKAGES), Node and python3"]
async fn real_hosted_pi_chatgpt_turn_with_no_account_left_ends_on_its_limit() {
    let folder = tempfile::tempdir().unwrap();
    let chat = Chat::whose_accounts_are_all_at_their_limit(folder.path());
    let turn = turn_on(&chat, folder.path(), "pi-limit", None).await;
    chat.check_the_turn_ended_on_the_limit(&turn, "websocket");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs real Pi 1.12.0 (PI_BIN), the Pi sign-in packages (THALAMUS_TEST_PI_AUTH_PACKAGES), Node and python3"]
async fn real_hosted_pi_chatgpt_turn_over_http_waits_for_a_saved_reset_and_goes_on() {
    let folder = tempfile::tempdir().unwrap();
    let chat = Chat::whose_reset_opens_the_account(folder.path());
    let turn = turn_on(&chat, folder.path(), "pi-http-reset", Some("sse")).await;
    chat.check_the_turn_went_on(&turn, "http");
}

/// The counter-check over HTTP: a turn that must not wait doesn't.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs real Pi 1.12.0 (PI_BIN), the Pi sign-in packages (THALAMUS_TEST_PI_AUTH_PACKAGES), Node and python3"]
async fn real_hosted_pi_chatgpt_turn_over_http_with_no_account_left_ends_on_its_limit() {
    let folder = tempfile::tempdir().unwrap();
    let chat = Chat::whose_accounts_are_all_at_their_limit(folder.path());
    let turn = turn_on(&chat, folder.path(), "pi-http-limit", Some("sse")).await;
    chat.check_the_turn_ended_on_the_limit(&turn, "http");
}
