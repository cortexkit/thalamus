//! Continuation questions through the plugin endpoints of OpenCode 2 and Pi.
use super::*;
use crate::routing::tests::Fake;

pub(crate) fn proof_calls(
    bridge: &str,
    session: &str,
    provider: &str,
    model: &str,
    window: &str,
) -> (Arc<Fake>, [Value; 2], Value) {
    let proof = json!({"account":"a", "credential_id":"c", "limit_window":window,
        "observed_at_ms":200, "resets_at_ms":500, "started_at_ms":100,
        "pool":"model-weekly", "retry_after_s":60});
    let output = std::process::Command::new("node")
        .current_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/../.."))
        .args([
            "--input-type=module",
            "--eval",
            r#"
            const [bridge, sessionId, provider, modelId, proof] = process.argv.slice(1);
            const requests = [];
            const routing = async (body) => {
              requests.push(body);
              return { choice: { account_id: 'a', credential_id: 'c' } };
            };
            if (bridge === 'opencode') {
              const { installRouting } = await import('./opencode2-plugin/thalamus/routing.ts');
              installRouting((_path, body) => routing(body));
            } else {
              const { installRouting } = await import('./pi-extension/thalamus/head/routing.ts');
              const connection = { routing };
              installRouting({ session: () => ({ connection }) });
            }
            const handle = globalThis[Symbol.for('cortexkit.routing')](sessionId);
            await handle.accountFor({ provider, modelId, request_id: 'first-question' });
            await handle.accountFor({ provider, modelId, request_id: 'next-question',
              mode: 'continue', after: 'first-question', exhausted: JSON.parse(proof) });
            console.log(JSON.stringify(requests));
        "#,
        ])
        .args([bridge, session, provider, model, &proof.to_string()])
        .output()
        .expect("Node with TypeScript support runs the plugin bridge");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let bodies: [Value; 2] = serde_json::from_slice(&output.stdout).expect("two bridge questions");
    assert_eq!(bodies[1]["exhausted"], proof);
    let mut expected = proof;
    expected.as_object_mut().unwrap().remove("started_at_ms");
    let fake = Fake::new();
    *fake.capabilities.lock().unwrap() = Some(["account_continue".to_owned()].into());
    *fake.answer.lock().unwrap() = Ok(json!({"account":{"account_id":"a","credential_id":"c"},
        "reason":{"decision_id":"bridge-choice"}}));
    (fake, bodies, expected)
}

pub(crate) async fn check_proof(fake: &Fake, first: &Value, expected: Value) {
    let asks = fake.account_requests();
    let continued = asks.last().expect("routing received the continuation");
    assert_eq!(
        continued["mode"], "continue",
        "the proof must lead to a typed question"
    );
    assert_eq!(continued["admission_id"], first["ask"]);
    assert_eq!(continued["exhausted"], expected);
    let observations = fake.observations(2).await;
    assert_eq!(observations[1]["kind"], "account_limit_exhausted");
    assert_eq!(observations[1]["admission_id"], first["ask"]);
}

/// A router whose first account met its limit, and which is told what to answer next.
pub(crate) fn saved_reset_router() -> Arc<Fake> {
    let fake = Fake::new();
    *fake.capabilities.lock().unwrap() = Some(["account_continue".to_owned()].into());
    *fake.answer.lock().unwrap() = Ok(json!({"account":{"account_id":"a","credential_id":"c"},
        "reason":{"decision_id":"first-choice"}}));
    fake
}

/// A plugin's requests in the middle of a turn, through its endpoint: it gets an
/// account, meets its limit, and asks to continue with `waits_for_capacity`. It is told
/// to wait while a saved reset is used, and then gets the same account again. `ask` is
/// the question that names the session; `exchange` sends one request. Answers the
/// question a further wait repeats.
pub(crate) async fn waits_for_a_saved_reset(
    fake: &Fake,
    mut ask: Value,
    exchange: impl AsyncFn(Value) -> Value,
) -> Value {
    const ASK_AGAIN_AT: u64 = 4_000_000_000_000;
    ask["refusals"] = json!(true);
    ask["waits_for_capacity"] = json!(true);
    ask["account_request_id"] = json!("first-question");
    let first = exchange(ask.clone()).await;
    assert_eq!(first["choice"]["credential_id"], "c", "{first}");
    ask["mode"] = json!("continue");
    ask["account_request_id"] = json!("next-question");
    ask["after"] = json!("first-question");
    ask["exhausted"] = json!({"account":"a", "credential_id":"c",
        "limit_window":"five_hour", "observed_at_ms":200, "started_at_ms":100});
    *fake.answer.lock().unwrap() = Ok(json!({"kind":"hold",
        "routing_code":"account_pool_exhausted", "until_ms":ASK_AGAIN_AT,
        "detail":{"waiting_for":"saved_reset"}}));
    for _ in 0..2 {
        let told = exchange(ask.clone()).await;
        assert_eq!(told["choice"], Value::Null, "{told}");
        assert_eq!(
            told["refused"],
            json!({"code":"concurrency_full", "routing_code":"account_pool_exhausted",
                "resets_at_ms":ASK_AGAIN_AT, "reason":"saved_reset"})
        );
    }
    *fake.answer.lock().unwrap() = Ok(json!({"kind":"offer", "account":"a",
        "credential_id":"c", "decision_id":"after-reset", "valid_until_ms":ASK_AGAIN_AT}));
    let again = exchange(ask.clone()).await;
    assert_eq!(again["choice"]["credential_id"], "c", "{again}");
    assert_eq!(again["ask"], first["ask"]);
    let asks = fake.account_requests();
    assert_eq!(asks.len(), 4, "{asks:?}");
    assert!(asks[1..].iter().all(|ask| ask["mode"] == "continue"));
    // Routing repeats its first answer to a selection id it has seen, with a time that
    // has passed. The plugin repeats its question word for word, so each repetition
    // gets a selection id here.
    let ids: std::collections::BTreeSet<_> = asks[1..]
        .iter()
        .map(|ask| ask["selection_id"].as_str().unwrap())
        .collect();
    assert_eq!(ids.len(), 3, "{asks:?}");
    ask
}
