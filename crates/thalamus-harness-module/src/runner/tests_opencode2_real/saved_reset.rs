//! The real ChatGPT sign-in plugin on a real OpenCode 2 whose account meets its five-hour
//! limit in the middle of a turn. The turn waits while routing says that a saved reset is
//! being used and then goes on by itself; with no account from routing it ends on the
//! limit. ChatGPT, routing and the vault are stand-ins
//! ([`crate::runner::test_saved_reset_real`]). OpenCode 2 talks to ChatGPT over a
//! WebSocket.
//!
//! `THALAMUS_TEST_OPENCODE_AUTH_PACKAGES` holds the plugin's install, laid out like a live
//! one: `openai-auth/node_modules/@cortexkit/opencode-openai-auth`.

use super::*;
use crate::runner::test_saved_reset_real::{Chat, Turn, PRELUDE, PROMPT};
use std::time::Duration;

const MODEL: &str = "gpt-5.6-luna";
const OTHER: &str = "gpt-5.6-other";

fn listed_model() -> Value {
    let model = |id: &str| {
        json!({"id": id, "name": id, "release_date": "2026-07-09",
            "attachment": false, "reasoning": false, "tool_call": true, "temperature": false,
            "limit": {"context": 200_000, "output": 32_000},
            "modalities": {"input": ["text"], "output": ["text"]}})
    };
    json!({"openai": {"id": "openai", "name": "OpenAI", "env": [], "npm": "@ai-sdk/openai",
        "models": {MODEL: model(MODEL), OTHER: model(OTHER)}}})
}

/// Keep the label short because the vault relay's socket path holds it.
async fn signed_in(
    chat: &Chat,
    label: &str,
    mc: Option<Arc<crate::runner::test_providers::Mc>>,
) -> Rig {
    let packages = std::path::PathBuf::from(
        std::env::var_os("THALAMUS_TEST_OPENCODE_AUTH_PACKAGES")
            .expect("THALAMUS_TEST_OPENCODE_AUTH_PACKAGES holds openai-auth's install"),
    );
    let prelude = crate::tests::scratch::scratch(&format!("{label}-prelude"));
    std::fs::write(
        prelude.join("package.json"),
        r#"{"type":"module","main":"index.mjs"}"#,
    )
    .unwrap();
    std::fs::write(
        prelude.join("index.mjs"),
        format!("{PRELUDE}\nexport default {{id: 'saved-reset-prelude', async setup() {{}}}};\n"),
    )
    .unwrap();
    let plugin = packages
        .join("openai-auth/node_modules/@cortexkit/opencode-openai-auth")
        .canonicalize()
        .unwrap();
    let hosts = crate::opencode2::Hosts {
        plugins: vec![prelude, plugin],
        logins: vec![thalamus_harness_opencode::host::Login {
            provider: "openai".into(),
            method: "openai-auth-vault".into(),
            plugin: Some("openai-auth".into()),
        }],
        env: chat.environment().into(),
        ..Default::default()
    };
    let rig = Rig::start_configured_host(
        label,
        mc,
        hosts,
        false,
        Some(true),
        (None, None),
        |root, config| {
            let state = root.join("sign-in-state");
            std::fs::create_dir_all(&state).unwrap();
            // The test has no network, so the host reads its model list from a file.
            let models = root.join("models.json");
            std::fs::write(&models, listed_model().to_string()).unwrap();
            config.hosts.env.extend(
                [
                    ("OPENCODE_OPENAI_AUTH_FILE", state.join("openai.json")),
                    (
                        "OPENCODE_OPENAI_AUTH_STATE_FILE",
                        state.join("openai-state.json"),
                    ),
                    (
                        "OPENCODE_OPENAI_AUTH_LOG_FILE",
                        state.join("opencode-openai-auth.log"),
                    ),
                    ("OPENCODE_OPENAI_AUTH_LOG_LEVEL", "debug".into()),
                    ("OPENCODE_MODELS_PATH", models),
                ]
                .map(|(name, value)| (name.to_owned(), value.display().to_string())),
            );
            config.providers["enabled_providers"]
                .as_array_mut()
                .unwrap()
                .push(json!("openai"));
        },
    )
    .await;
    Chat::sign_in(&rig.vault.as_ref().unwrap().vault);
    // The first server's plugin read the vault before it had the account.
    rig.running.host().restart_server().await.unwrap();
    rig.runner
        .set_routing(crate::routing::Relay::new(chat.routing.clone()));
    rig
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs real OpenCode, python3 and THALAMUS_TEST_OPENCODE_AUTH_PACKAGES"]
async fn real_opencode2_chatgpt_priority_changes_take_the_new_view() {
    let folder = crate::tests::scratch::scratch("oc2-speed-chatgpt");
    let chat = Chat::for_priority(&folder);
    let mc = Arc::new(crate::runner::test_providers::Mc::default());
    let rig = signed_in(&chat, "oc2-speed", Some(mc.clone())).await;
    let binding = rig.binding("ses_priority0001");
    let mut managed = plan(&["aft"]);
    managed["compaction_item"] = json!({"provider":"magic-context","preset":"head"});
    chat.check_priority(&rig.runner, &binding, &mc, MODEL, managed, false)
        .await;
    rig.running.shutdown().await;
}

async fn change_model(label: &str, refuses: bool) {
    let folder = crate::tests::scratch::scratch(&format!("{label}-chatgpt"));
    let chat = Chat::for_models(&folder);
    let rig = signed_in(&chat, label, None).await;
    let binding = rig.binding("ses_models0001");
    chat.check_model_change(
        &rig.runner,
        &binding,
        (MODEL, OTHER),
        plan(&["aft"]),
        refuses,
    )
    .await;
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs real OpenCode, python3 and THALAMUS_TEST_OPENCODE_AUTH_PACKAGES"]
async fn real_opencode2_chatgpt_asks_for_an_account_with_a_newly_picked_model() {
    change_model("oc2-models", false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs real OpenCode, python3 and THALAMUS_TEST_OPENCODE_AUTH_PACKAGES"]
async fn real_opencode2_chatgpt_asks_again_when_a_picked_model_is_refused() {
    change_model("oc2-refuse", true).await;
}

async fn turn_on(chat: &Chat, label: &str) -> Turn {
    let rig = signed_in(chat, label, None).await;
    let binding = rig.binding("ses_savedreset01");
    let send = json!({"send_id": "saved-reset", "prompt": PROMPT,
        "model": {"provider": "openai", "model": MODEL}, "plan": plan(&["aft"])});
    let deadline = tokio::time::Instant::now() + Duration::from_secs(90);
    // A new server's plugins sign in before their models can be chosen.
    let run = loop {
        let body = json!({"method": "session.send", "params": send}).to_string();
        let reply = Box::pin(rig.runner.dispatch(&binding, body.as_bytes())).await;
        match reply.map(|reply| serde_json::from_str::<Value>(&reply).unwrap()) {
            Ok(reply) if !reply["run_id"].is_null() => break reply["run_id"].clone(),
            Err(refusal) if refusal.code != "transient" => panic!("{refusal:?}"),
            reply => assert!(
                tokio::time::Instant::now() < deadline,
                "the turn never started: {reply:?}"
            ),
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    };
    let statuses = Turn::follow(async || {
        rig.call(&binding, "run.status", json!({"run_id": run}))
            .await
    })
    .await;
    // Long enough to see a late retry or a second turn.
    tokio::time::sleep(Duration::from_secs(5)).await;
    let history = rig
        .call(
            &binding,
            "session.history",
            json!({"limit": 20, "form": "display"}),
        )
        .await;
    let turn = Turn {
        statuses,
        rows: Turn::rows(&history),
    };
    let calls = rig
        .provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, body)| body["name"] == "bash")
        .count();
    let log = rig.root.join("sign-in-state/opencode-openai-auth.log");
    chat.keep_evidence(label, &log, &turn);
    rig.running.shutdown().await;
    assert_eq!(calls, 1, "the turn's tool call must run once");
    turn
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode in THALAMUS_OPENCODE2_BIN, python3 and openai-auth in THALAMUS_TEST_OPENCODE_AUTH_PACKAGES"]
async fn real_opencode2_chatgpt_turn_waits_for_a_saved_reset_and_goes_on() {
    let folder = crate::tests::scratch::scratch("oc2-reset-chatgpt");
    let chat = Chat::whose_reset_opens_the_account(&folder);
    let turn = turn_on(&chat, "oc2-reset").await;
    chat.check_the_turn_went_on(&turn, "websocket");
}

/// The counter-check: a turn that must not wait doesn't.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode in THALAMUS_OPENCODE2_BIN, python3 and openai-auth in THALAMUS_TEST_OPENCODE_AUTH_PACKAGES"]
async fn real_opencode2_chatgpt_turn_with_no_account_left_ends_on_its_limit() {
    let folder = crate::tests::scratch::scratch("oc2-limit-chatgpt");
    let chat = Chat::whose_accounts_are_all_at_their_limit(&folder);
    let turn = turn_on(&chat, "oc2-limit").await;
    chat.check_the_turn_ended_on_the_limit(&turn, "websocket");
}
