//! Late results a session's tool providers keep for the module.
use super::*;
use crate::runner::stand_in::{fixture, owner, Fixture};

/// A plan whose tool items name `providers`, each with no tools.
fn plan(providers: &[&str]) -> Value {
    let mut canonical = providers.to_vec();
    canonical.sort();
    let composition = json!({"providers":canonical.iter().map(|p| json!({"provider":p,"tools":[]})).collect::<Vec<_>>(),"step_transform_items":[]});
    json!({"tool_items":providers.iter().map(|p| json!({"provider":p,"preset":"default","params":{}})).collect::<Vec<_>>(),
        "system_text_items":[],"step_transform_items":[],"composition_digest":cortexkit_role_tool_provider::catalog::composition_digest(&composition).unwrap(),"composition":composition})
}

async fn admit(f: &Fixture, plan: Value) -> Result<Value, Refusal> {
    let mut request = send("ordinary prompt", "start");
    request["plan"] = plan;
    f.call(&owner(), ops::SESSION_SEND, request).await
}

/// The module reads the late-results feed of every provider a hosted session's plan
/// names from the runner's first periodic pass over its sessions (`Runner::sweep`) on, with
/// no call or command waiting: a provider keeps an
/// entry until the module acknowledges it, also one for a call nobody waits for any more
/// (the module restarted, or the call gave up). Each entry is stored and the page
/// acknowledged, so the provider can erase it.
#[tokio::test]
async fn a_hosted_sessions_provider_feeds_are_drained_with_nothing_waiting() {
    let f = fixture();
    admit(&f, plan(&["magic-context"])).await.unwrap();
    for i in 0..3 {
        f.provider
            .late
            .lock()
            .unwrap()
            .push(json!({"kind":"result","event_id":format!("old-{i}"),
            "call_key":format!("gone-{i}"),"custodian":format!("reserved:{}", crate::MODULE_ID),
            "result":{"content":[]}}));
    }
    f.runner.sweep().await;
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while !f
            .provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|(module, body)| {
                module == "magic-context"
                    && body["name"] == "late_results.ack"
                    && body["arguments"]["through"]["seq"] == 3
            })
        {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the feed wasn't read and acknowledged");
    for i in 0..3 {
        assert_eq!(
            f.runner
                .ledger
                .lock()
                .unwrap()
                .late_entries("magic-context", &format!("gone-{i}"))
                .unwrap()
                .len(),
            1,
            "an entry nobody waits for is stored until it expires"
        );
    }
}
