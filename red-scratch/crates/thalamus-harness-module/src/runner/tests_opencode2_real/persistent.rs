//! Persistent reasoning (llm-runner 9.3.7) on the real OpenCode 2 with an OpenAI API key.
use super::*;
use crate::runner::effort_catalog::{tests::Fusiform, Catalog};
use std::path::Path;

fn configure(root: &Path, providers: &mut Value) {
    sealed_launch::configure_responses(root, providers);
    let mut platform = providers["provider"]["responses-probe"].clone();
    platform["models"] = json!({"gpt-6.3-astra": {"name": "Persistent probe",
        "limit": {"context": 32768, "output": 1024}}});
    providers["provider"]["openai-platform"] = platform;
    providers["enabled_providers"] = json!(["probe", "openai-platform"]);
}

fn timing(body: &Value) -> Vec<&str> {
    let input = body["input"].as_array().unwrap();
    let kinds = input.iter().filter_map(|item| item["type"].as_str());
    kinds
        .filter(|kind| {
            kind.starts_with("clock_")
                || matches!(*kind, "reasoning_deadline" | "current_time_reminder")
        })
        .collect()
}

/// A persistent run asks for the mode in each request and sends the timing items of its
/// earlier replies back; an ordinary run after it does neither. A reply that is cut at the
/// deadline ends its run with an error and stays in the chat.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.6.0 or later in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_persistent_run_reasons_against_a_deadline() {
    let rig = Rig::start_configured(
        "real-opencode2-persistent",
        None,
        Default::default(),
        false,
        None,
        (None, None),
        configure,
    )
    .await;
    let catalog = std::sync::Arc::new(Fusiform::default());
    catalog
        .media
        .lock()
        .unwrap()
        .insert("capability.persistent_reasoning".into(), json!(true));
    rig.runner.set_effort_catalog(Catalog::new(catalog));
    let binding = rig.binding("ses_persistent");
    let described = rig.call(&binding, "role.describe", json!({})).await;
    let groups = described["capabilities"].as_array().unwrap();
    assert!(groups.contains(&json!("persistent_reasoning")));

    let first = json!({"prompt": "RESPONSES_REPLAY_TOOL, then go on.", "send_id": "first",
        "reasoning_mode": "persistent", "plan": plan(&["aft", "prefrontal-core"]),
        "model": {"provider": "openai-platform", "model": "gpt-6.3-astra"}});
    let status = rig.turn(&binding, first).await;
    assert_eq!(status["state"], "completed", "{status}");
    let ordinary = json!({"prompt": "ORDINARY_RUN", "send_id": "second"});
    let status = rig.turn(&binding, ordinary).await;
    assert_eq!(status["state"], "completed", "{status}");
    let cut = json!({"prompt": "DEADLINE_CUT", "send_id": "third",
        "reasoning_mode": "persistent"});
    let status = rig.turn(&binding, cut).await;
    let asked = json!({"persistent": {"deadline": "24h"}});
    let modes: Vec<bool> = rig
        .captures()
        .iter()
        .map(|request| request["body"]["reasoning"]["experimental"] == asked)
        .collect();
    assert_eq!(modes, [true, true, false, true]);
    assert_eq!(status["state"], "error", "{status}");
    assert_eq!(
        status["error"]["provider_code"], "reasoning_deadline",
        "{status}"
    );
    assert_eq!(status["error"]["class"], "permanent", "{status}");

    let requests = rig.captures();
    let bodies: Vec<&Value> = requests.iter().map(|request| &request["body"]).collect();
    let clock = json!({"type": "clock"});
    let first_reply = [
        "reasoning_deadline",
        "current_time_reminder",
        "clock_call",
        "clock_call_output",
    ];
    for (index, persistent) in [true, true, false, true].into_iter().enumerate() {
        let body = bodies[index];
        let reasoning = &body["reasoning"];
        let tools = body["tools"].as_array().unwrap();
        assert_eq!(tools.contains(&clock), persistent, "{body}");
        if persistent {
            assert!(reasoning.get("effort").is_none(), "{body}");
        }
    }
    assert!(timing(bodies[0]).is_empty());
    assert_eq!(timing(bodies[1]), first_reply);
    assert!(timing(bodies[2]).is_empty(), "an ordinary request has none");
    assert!(timing(bodies[3]).starts_with(&first_reply));
    let read = rig.call(&binding, "session.read", json!({})).await;
    assert!(read.to_string().contains("clock"), "{read}");
    rig.running.shutdown().await;
}
