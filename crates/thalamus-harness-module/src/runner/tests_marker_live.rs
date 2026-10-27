//! Stock OpenCode's native loading and host-history paging across a logical cut.
use super::*;
use crate::compaction::contract::{
    lineage::MessageRef,
    view::{CompactionView, ViewCut, ViewRange},
};
use std::os::unix::fs::PermissionsExt;
use std::path::Path;

async fn call(runner: &Runner, binding: &Binding, method: &str, params: Value) -> Value {
    let request = json!({"method":method,"params":params}).to_string();
    serde_json::from_str(
        &Box::pin(runner.dispatch(binding, request.as_bytes()))
            .await
            .unwrap(),
    )
    .unwrap()
}

async fn turn(runner: &Runner, binding: &Binding, params: Value) {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(120);
    loop {
        let reply = call(runner, binding, "session.send", params.clone()).await;
        if !reply["run_id"].is_null() {
            let result = settle(runner, binding, &reply["run_id"], 120).await;
            assert_eq!(result["state"], "completed", "{result}");
            return;
        }
        assert!(tokio::time::Instant::now() < deadline, "{reply}");
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
}

fn mids(page: &Value) -> Vec<Value> {
    page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["mid"].clone())
        .collect()
}

pub(super) async fn prove_window_and_paging(
    config: crate::opencode::Config,
    root: &Path,
    original_binding: &Binding,
    model: &Value,
) {
    let _ = tracing_subscriber::fmt()
        .with_test_writer()
        .with_max_level(tracing::Level::WARN)
        .try_init();
    eprintln!("LOGICAL_NATIVE_PROOF_START");
    let proof_root = root.join("logical-marker-runner");
    eprintln!("LOGICAL_NATIVE_PROOF_ROOT {}", proof_root.display());
    std::fs::create_dir_all(&proof_root).unwrap();
    let (owned_store, ledger) = crate::tests::open(&proof_root.join("store.db"));
    let store = &owned_store;
    let plans = fakes::FakeProvider::with_modules(&["aft", "prefrontal-core", "magic-context"]);
    let mut manager = crate::opencode::Manager::new_with_store(
        config,
        proof_root.clone(),
        ledger.clone(),
        Arc::new(crate::health::Health::default()),
        Some(store.clone()),
    )
    .unwrap();
    manager.serve_native_tools_from(Arc::new(fakes::ProviderHandle(plans.clone())));
    let owned_manager = Arc::new(manager);
    let manager = &owned_manager;
    let owned_runner = Runner::new(
        store.clone(),
        crate::high_water::test_handle(store),
        ledger,
        manager.clone(),
        Some(Arc::new(fakes::ProviderHandle(plans))),
    )
    .unwrap();
    let runner = &owned_runner;
    manager.set_runner(runner);
    let _watcher = runner.spawn_watcher();
    let mut binding = original_binding.clone();
    binding.identity = BindIdentity::new(
        Path::new(&binding.identity.project_root),
        "opencode",
        "logical-marker-proof",
    );
    let reference = binding.session_ref().unwrap();
    let mc = Arc::new(compaction_tests::Mc::default());
    let bus = Arc::new(compaction_tests::Bus::default());
    compaction_tests::attach_to_runner(runner, store, runner.clock.clone(), &mc, &bus);
    let captures = proof_root.join("native-hook-captures");
    std::fs::create_dir_all(&captures).unwrap();
    std::fs::set_permissions(&captures, std::fs::Permissions::from_mode(0o700)).unwrap();
    struct Restore(std::ffi::OsString);
    impl Drop for Restore {
        fn drop(&mut self) {
            if self.0.is_empty() {
                std::env::remove_var(super::super::crash_hook::CRASH_DIR_ENV);
            } else {
                std::env::set_var(super::super::crash_hook::CRASH_DIR_ENV, &self.0);
            }
        }
    }
    let _restore =
        Restore(std::env::var_os(super::super::crash_hook::CRASH_DIR_ENV).unwrap_or_default());
    std::env::set_var(super::super::crash_hook::CRASH_DIR_ENV, &captures);
    let first = json!({"prompt":"A prefix before the cut.","send_id":"logical-1","model":model,"plan":compaction_tests::plan()});
    turn(runner, &binding, first).await;
    eprintln!("LOGICAL_NATIVE_PROOF_FIRST_TURN_COMPLETE");
    turn(
        runner,
        &binding,
        json!({"prompt":"A retained tail.","send_id":"logical-2","model":model}),
    )
    .await;
    eprintln!("LOGICAL_NATIVE_PROOF_SECOND_TURN_COMPLETE");
    let before = call(runner, &binding, "session.read", json!({})).await;
    assert_eq!(before["messages"].as_array().unwrap().len(), 4, "{before}");
    let old_mids = mids(&before);
    let history = call(runner, &binding, "session.history", json!({"limit":1})).await;
    let cursor = history["older"].clone();
    assert!(cursor.is_string(), "{history}");
    let history_version = history["history_version"].clone();
    assert!(history_version.is_u64(), "{history}");
    let view = CompactionView::new(
        &reference,
        1,
        before["lineage_id"].as_str().unwrap(),
        MessageRef {
            ordinal: 3,
            mid: old_mids[3].as_str().unwrap().into(),
        },
        vec![
            ViewRange::replace(
                0,
                2,
                json!([{"info":{"role":"user"},"parts":[{"type":"text","text":"Prefix folded."}]}])
                    .to_string(),
            ),
            ViewRange::keep(2, 4),
        ],
    )
    .with_cut(ViewCut::new("logical-marker-proof", 1));
    compaction_tests::deliver_to(runner, &mc, &view).await;
    let prepared = runner
        .store
        .snapshot(&reference, |tx| tx.prepared_cut::<Value>())
        .unwrap()
        .unwrap();
    let pair = prepared["pair"].as_array().unwrap();
    let pair_mids: Vec<_> = pair
        .iter()
        .map(|message| message["info"]["id"].clone())
        .collect();
    let cut_time = before["messages"][1]["message"]["info"]["time"]["created"].clone();
    for message in pair {
        assert_eq!(message["info"]["time"]["created"], cut_time);
    }
    assert!(pair[0]["parts"][0].get("tail_start_id").is_none());
    // A pending older render may defer one cut step. Only the shipped hook may
    // activate the pair: bypassing its reply would leave its cached view unadopted.
    for attempt in 0..2 {
        turn(runner, &binding, json!({"prompt":"Apply the prepared cut.","send_id":format!("logical-cut-{attempt}"),"model":model})).await;
        if call(runner, &binding, "session.head", json!({})).await["first_ordinal"] == 2 {
            break;
        }
    }
    let at_cut = call(runner, &binding, "session.read", json!({})).await;
    assert_eq!(
        call(runner, &binding, "session.head", json!({})).await["first_ordinal"],
        2
    );
    let retained = mids(&at_cut);
    assert_eq!(retained[..2], old_mids[2..]);
    eprintln!("LOGICAL_NATIVE_PROOF_CUT_ACTIVE");

    let session = runner.session(&reference).unwrap().unwrap();
    let (endpoint, _, _) = manager.runner_test_endpoint(&session.key).await;
    use base64::Engine as _;
    let auth = format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode(format!("opencode:{}", endpoint.password))
    );
    let native = super::super::real_system_tests::http(
        &format!(
            "{}/session/{}/message",
            endpoint.base_url,
            session.host.as_ref().unwrap().native_id.0
        ),
        Some(&auth),
        "GET",
        Value::Null,
    )
    .await;
    let native_ids: Vec<_> = native
        .as_array()
        .unwrap()
        .iter()
        .map(|message| message["info"]["id"].clone())
        .collect();
    let expected_native: Vec<_> = old_mids[..2]
        .iter()
        .chain(pair_mids.iter())
        .chain(retained.iter())
        .cloned()
        .collect();
    assert_eq!(native_ids, expected_native);
    let next_ordinal = at_cut["messages"].as_array().unwrap().last().unwrap()["ordinal"]
        .as_u64()
        .unwrap()
        + 1;
    turn(runner, &binding, json!({"prompt":"A new input after the marker.","send_id":"logical-after-cut","model":model})).await;
    let after = call(runner, &binding, "session.read", json!({})).await;
    let next = after["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["ordinal"] == next_ordinal)
        .unwrap();
    assert_eq!(next["role"], "user");
    let expected: Vec<_> = pair_mids
        .iter()
        .chain(retained.iter())
        .cloned()
        .chain(std::iter::once(next["mid"].clone()))
        .collect();
    let traces = captures.join("runner-model-input-traces.jsonl");
    let observed = tokio::time::timeout(std::time::Duration::from_secs(30), async {
        loop {
            let text = std::fs::read_to_string(&traces).unwrap_or_default();
            for line in text.lines() {
                let trace: Value = serde_json::from_str(line).unwrap();
                if trace["session_ref"] == reference
                    && trace["input"]["native_mids"][0] == pair_mids[0]
                {
                    return trace["input"]["native_mids"].clone();
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("no actual native hook input was captured after the marker");
    assert_eq!(
        observed,
        json!(expected),
        "stock filterCompacted loaded outside its logical cut"
    );
    eprintln!("LOGICAL_NATIVE_PROOF_ACTUAL_HOOK_INPUT {observed}");
    assert!(after["messages"]
        .as_array()
        .unwrap()
        .iter()
        .all(|entry| !pair_mids.contains(&entry["mid"])));
    let older = call(
        runner,
        &binding,
        "session.history",
        json!({"cursor":cursor,"limit":128}),
    )
    .await;
    assert_eq!(older["history_version"], history_version);
    assert_eq!(mids(&older), old_mids[..3]);
    assert!(older["messages"]
        .as_array()
        .unwrap()
        .iter()
        .all(|entry| !pair_mids.contains(&entry["mid"])));
    let expected_history: Vec<_> = old_mids[..2]
        .iter()
        .chain(mids(&after).iter())
        .cloned()
        .collect();
    let mut page = call(runner, &binding, "session.history", json!({"limit":1})).await;
    let mut paged = Vec::new();
    loop {
        assert!(
            !page["messages"].as_array().unwrap().is_empty(),
            "history returned a control-only page: {page}"
        );
        paged.extend(mids(&page));
        assert!(
            paged.len() <= expected_history.len(),
            "history cursor did not advance"
        );
        let Some(cursor) = page["older"].as_str() else {
            break;
        };
        page = call(
            runner,
            &binding,
            "session.history",
            json!({"cursor":cursor,"limit":1}),
        )
        .await;
    }
    paged.reverse();
    assert_eq!(paged, expected_history);
    for mid in &pair_mids {
        assert!(runner
            .store
            .snapshot(&reference, |tx| tx
                .message_assignment(mid.as_str().unwrap()))
            .unwrap()
            .is_none());
    }
    assert_eq!(
        call(runner, &binding, "harness.delete", json!({})).await,
        json!({"ok":true})
    );
    manager.shutdown().await;
}
