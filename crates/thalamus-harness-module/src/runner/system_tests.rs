use super::{store::join_system, tests::*, *};

async fn admitted() -> (Fixture, String, String) {
    admitted_with_system(Some("Persona\n\nAFT\n\nMagic Context")).await
}

async fn admitted_with_system(system: Option<&str>) -> (Fixture, String, String) {
    let f = fixture();
    let mut params = json!({"prompt":"hello", "send_id":"system-1", "retention":60});
    if let Some(system) = system {
        params["system"] = json!(system);
    }
    f.call(&owner(), "session.send", params).await.unwrap();
    let session_ref = owner().session_ref().unwrap();
    let native = f
        .runner
        .session(&session_ref)
        .unwrap()
        .unwrap()
        .host
        .unwrap()
        .native_id
        .0;
    (f, session_ref, native)
}

#[tokio::test]
async fn absent_or_empty_plan_text_preserves_the_exact_frozen_host() {
    for plan in [None, Some("")] {
        let (f, key, native) = admitted_with_system(plan).await;
        let host = "Host\nToday's date: Monday\n";
        assert_eq!(
            f.runner
                .store
                .compose_system(&key, &native, "p/m", host)
                .unwrap(),
            host
        );
        assert_eq!(
            f.runner
                .store
                .compose_system(&key, &native, "p/m", "Edited host")
                .unwrap(),
            host
        );
    }
}

#[tokio::test]
async fn steady_state_composition_takes_no_write_transaction() {
    let (f, key, native) = admitted().await;
    let before = f.runner.store.write_transactions();
    let first = f
        .runner
        .store
        .compose_system(&key, &native, "p/m", "Frozen host")
        .unwrap();
    assert_eq!(
        f.runner.store.write_transactions(),
        before + 1,
        "first capture did not use the counted write transaction"
    );
    for host in ["Frozen host", "Changed host", "A different day"] {
        assert_eq!(
            f.runner
                .store
                .compose_system(&key, &native, "p/m", host)
                .unwrap(),
            first
        );
        assert_eq!(
            f.runner.store.write_transactions(),
            before + 1,
            "steady-state composition took a write transaction"
        );
    }
    assert_eq!(
        f.runner
            .store
            .compose_system(&key, &native, "p/other", "New model header")
            .unwrap(),
        "New model header\n\nPersona\n\nAFT\n\nMagic Context"
    );
    assert_eq!(
        f.runner.store.write_transactions(),
        before + 2,
        "model refreeze did not use the counted write transaction"
    );
}

#[tokio::test]
async fn placement_is_one_entry_with_exact_separator_and_plan_order() {
    let (f, key, native) = admitted().await;
    let text = f
        .runner
        .store
        .compose_system(
            &key,
            &native,
            "provider/model",
            "Host\nToday's date: Monday",
        )
        .unwrap();
    assert_eq!(
        text,
        "Host\nToday's date: Monday\n\nPersona\n\nAFT\n\nMagic Context"
    );
}

#[tokio::test]
async fn freezes_host_bytes_without_writing_again_and_refreezes_on_first_new_model_request() {
    let (f, key, native) = admitted().await;
    let compose = |model, host| {
        f.runner
            .store
            .compose_system(&key, &native, model, host)
            .unwrap()
    };
    let first = compose("provider/model", "Host\nToday's date: Monday");
    let writes = || f.store.with_conn(|c| Ok(c.total_changes())).unwrap();
    let before = writes();
    assert_eq!(
        compose("provider/model", "Changed AGENTS.md\nToday's date: Tuesday"),
        first
    );
    assert_eq!(
        writes(),
        before,
        "steady-state composition wrote to the store"
    );
    assert_eq!(
        compose("provider/other", "New model header"),
        "New model header\n\nPersona\n\nAFT\n\nMagic Context"
    );
    assert_eq!(
        compose("provider/other", "Yet another day"),
        "New model header\n\nPersona\n\nAFT\n\nMagic Context"
    );
}

#[tokio::test]
async fn frozen_prefix_survives_store_reopen() {
    let (f, key, native) = admitted().await;
    let first = f
        .runner
        .store
        .compose_system(&key, &native, "p/m", "Frozen host")
        .unwrap();
    let path = f._dir.path().join("store.db");
    let _dir = f._dir;
    drop(f.runner);
    drop(f.host);
    drop(f.ledger);
    drop(f.store);
    let (reopened, _) = crate::tests::open(&path);
    let store = store::Store::open(reopened).unwrap();
    assert_eq!(
        store
            .compose_system(&key, &native, "p/m", "Live host after restart")
            .unwrap(),
        first
    );
}

#[tokio::test]
async fn new_lineage_refreezes_even_if_an_old_prefix_row_remains() {
    let (f, key, native) = admitted().await;
    f.runner
        .store
        .compose_system(&key, &native, "p/m", "Old lineage host")
        .unwrap();
    let mut session = f.runner.session(&key).unwrap().unwrap();
    session.lineage = "new-lineage".into();
    f.runner
        .store
        .write(&key, |tx| tx.put_session(&session, f.runner.now()))
        .unwrap();
    assert_eq!(
        f.runner
            .store
            .compose_system(&key, &native, "p/m", "New lineage host")
            .unwrap(),
        "New lineage host\n\nPersona\n\nAFT\n\nMagic Context"
    );
}

#[tokio::test]
async fn bridge_system_route_serves_the_modules_durable_composition() {
    let (f, key, native) = admitted().await;
    let bridge = crate::bridge::Bridge::with_shim_store_for_tests(
        Arc::new(crate::health::Health::default()),
        f.store.clone(),
    )
    .unwrap();
    let launch = bridge.launch().unwrap();
    launch.set_runner_session(Some(&key));
    let auth = format!("Bearer {}", launch.token);
    let reply = http(&format!("{}/bridge/v2/admit", bridge.url), Some(&auth), "POST", json!({"protocol_version":2,"request_id":uuid::Uuid::new_v4(),"session_id":native,"plugin_version":"0.1.0","bridge_protocols":crate::bridge::bridge_protocols(),"opencode_version":"1.18.35","capabilities":{"model_send_gate":true,"tool_gate":true,"observe_hooks":["event","chat.message","tool.execute.after"],"native_tools":false}})).await;
    assert_eq!(reply["runner_managed"], true);
    for host in ["Original host", "Changed host"] {
        let reply = http(&format!("{}/bridge/v3/shim/system", bridge.url), Some(&auth), "POST", json!({"protocol_version":3,"request_id":uuid::Uuid::new_v4(),"session_id":native,"model":"p/m","host_system":host})).await;
        assert_eq!(
            reply["system"],
            "Original host\n\nPersona\n\nAFT\n\nMagic Context"
        );
    }
}

/// OpenCode's host text names the host's private session folder; the shim writes the plan's
/// root over it, in either spelling, before the text is frozen, and reports the root's git
/// status. Later requests replay the frozen bytes whatever the host sends.
#[tokio::test]
async fn system_text_names_the_plan_root_instead_of_the_session_folder() {
    let (f, key, native) = admitted().await;
    let bridge = crate::bridge::Bridge::with_shim_store_for_tests(
        Arc::new(crate::health::Health::default()),
        f.store.clone(),
    )
    .unwrap();
    let launch = bridge.launch().unwrap();
    launch.set_runner_session(Some(&key));
    let folder = std::path::Path::new("/state/launch-a/work");
    launch.set_session_paths(
        thalamus_harness_opencode::runner::host_text::SessionPaths::with_git_status(
            folder,
            std::path::Path::new("/plan/root"),
            false,
        ),
    );
    let auth = format!("Bearer {}", launch.token);
    let reply = http(&format!("{}/bridge/v2/admit", bridge.url), Some(&auth), "POST", json!({"protocol_version":2,"request_id":uuid::Uuid::new_v4(),"session_id":native,"plugin_version":"0.1.0","bridge_protocols":crate::bridge::bridge_protocols(),"opencode_version":"1.18.35","capabilities":{"model_send_gate":true,"tool_gate":true,"observe_hooks":["event","chat.message","tool.execute.after"],"native_tools":false}})).await;
    assert_eq!(reply["runner_managed"], true);
    let host = "<env>\n  Working directory: /state/launch-a/work\n  Workspace root folder: /state/launch-a/work\n  Is directory a git repo: yes\n</env>\nSee /state/launch-a/work/src.";
    let expected = "<env>\n  Working directory: /plan/root\n  Workspace root folder: /plan/root\n  Is directory a git repo: no\n</env>\nSee /plan/root/src.\n\nPersona\n\nAFT\n\nMagic Context";
    for sent in [host, "Changed host naming /state/launch-a/work"] {
        let reply = http(&format!("{}/bridge/v3/shim/system", bridge.url), Some(&auth), "POST", json!({"protocol_version":3,"request_id":uuid::Uuid::new_v4(),"session_id":native,"model":"p/m","host_system":sent})).await;
        assert_eq!(reply["system"], expected);
    }
    let frozen: String = f
        .store
        .with_conn(|c| {
            c.query_row(
                "SELECT host FROM harness_runner_system WHERE session_ref=?1",
                [&key],
                |r| r.get(0),
            )
        })
        .unwrap();
    assert!(!frozen.contains(folder.to_str().unwrap()), "{frozen}");
}

#[tokio::test]
async fn expiry_erases_prefix_and_new_lineage_captures_fresh_host() {
    let (f, key, native) = admitted().await;
    let first = f
        .runner
        .store
        .compose_system(&key, &native, "p/m", "Old host")
        .unwrap();
    f.host.answer(&f.host.only(), "done", None);
    f.call(&owner(), "session.head", json!({})).await.unwrap();
    f.clock
        .fetch_add(61_000, std::sync::atomic::Ordering::SeqCst);
    f.runner.sweep().await;
    let count: i64 = f
        .store
        .with_conn(|c| {
            c.query_row("SELECT count(*) FROM harness_runner_system", [], |r| {
                r.get(0)
            })
        })
        .unwrap();
    assert_eq!(count, 0, "expiry retained session content");
    assert!(f
        .runner
        .store
        .compose_system(&key, &native, "p/m", "Expired host")
        .is_err());
    f.call(
        &owner(),
        "session.send",
        json!({"prompt":"again", "send_id":"system-2", "system":"New plan"}),
    )
    .await
    .unwrap();
    let native = f
        .runner
        .session(&key)
        .unwrap()
        .unwrap()
        .host
        .unwrap()
        .native_id
        .0;
    let second = f
        .runner
        .store
        .compose_system(&key, &native, "p/m", "Fresh host")
        .unwrap();
    assert_ne!(second, first);
    assert_eq!(second, "Fresh host\n\nNew plan");
    assert!(f
        .runner
        .store
        .compose_system(&key, "ses_other", "p/m", "Other host")
        .is_err());
}

#[test]
fn standalone_magic_context_vectors_match_composed_bytes() {
    // The fixture preserves standalone OpenCode captures from Magic Context's
    // pinned generator, rather than constructing expected text with our join.
    let vectors: Value =
        serde_json::from_str(include_str!("../../testdata/standalone-system-parity.json")).unwrap();
    let rows = vectors["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 8);
    for row in rows {
        assert_eq!(
            join_system(
                vectors["host_prompt"].as_str().unwrap(),
                row["catalog_text"].as_str().unwrap()
            ),
            row["standalone_system"].as_str().unwrap(),
            "{}",
            row["configuration"]
        );
    }
}

#[tokio::test]
async fn magic_context_missing_tool_text_refusal_reaches_caller_by_provider_and_code() {
    for missing in ["ctx_expand", "ctx_search", "ctx_note"] {
        let f = fixture();
        *f.provider.require_mc_text_tools.lock().unwrap() = true;
        let tools: Vec<Value> = ["ctx_expand", "ctx_note", "ctx_search"]
            .into_iter()
            .filter(|name| *name != missing)
            .map(|name| json!({"name":name, "capabilities":[]}))
            .collect();
        let composition = json!({"providers":[{"provider":"magic-context", "tools":tools}], "step_transform_items":[]});
        let plan = json!({"tool_items":[{"provider":"magic-context", "preset":"head", "params":{}}], "system_text_items":[{"provider":"magic-context", "preset":"head", "params":{}}], "step_transform_items":[], "composition_digest":cortexkit_role_tool_provider::catalog::composition_digest(&composition).unwrap(), "composition":composition});
        let refusal = f
            .call(
                &owner(),
                "session.send",
                json!({"prompt":"hello", "send_id":"refused", "plan":plan}),
            )
            .await
            .unwrap_err();
        assert_eq!(refusal.code, "fetch_unavailable");
        assert_eq!(
            refusal.detail,
            Some(
                json!({"provider":"magic-context", "reason":"refused", "provider_code":"invalid_request"})
            )
        );
        assert_eq!(f.sessions_written(), 0);
        assert!(f.host.launches.lock().unwrap().is_empty());
    }
}

/// POST or GET `url` with a JSON body, returning the JSON reply (`null` when empty). A
/// server error on a POST is a reply some tests read; anything else unsuccessful fails.
pub(super) async fn http(url: &str, auth: Option<&str>, method: &str, body: Value) -> Value {
    use http_body_util::{BodyExt, Full};
    use hyper::body::Bytes;
    let client = hyper_util::client::legacy::Client::builder(hyper_util::rt::TokioExecutor::new())
        .build_http::<Full<Bytes>>();
    let mut request = hyper::Request::builder()
        .method(method)
        .uri(url)
        .header("content-type", "application/json");
    if let Some(auth) = auth {
        request = request.header("authorization", auth);
    }
    let response = client
        .request(
            request
                .body(Full::new(Bytes::from(body.to_string())))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    assert!(
        status.is_success() || (method == "POST" && status.is_server_error()),
        "HTTP {status}: {}",
        String::from_utf8_lossy(&bytes)
    );
    serde_json::from_slice(&bytes).unwrap_or(Value::Null)
}
