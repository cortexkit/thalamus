use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_interrupt_compaction_facts_and_model_request_bytes() {
    let mut requests = Vec::new();
    for declares in [false, true] {
        let rig = Rig::start("real-claude-code-compaction-host").await;
        let mc = Arc::new(Mc::default());
        if declares {
            mc.provides
                .lock()
                .unwrap()
                .push(cortexkit_role_compaction::COMPACTION_HOST_PARTS_PROVIDES.into());
        }
        attach_to_runner(&rig.runner, &rig.store, &mc);
        let gateway = rig.through_gateway().await;
        let binding = rig.binding("cc-compaction-host");
        let mut managed = plan();
        managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
        let first = rig.turn(&binding, json!({"prompt": "[[script:plain]] before the stop", "send_id": "before", "model": model(), "plan": managed})).await;
        assert_eq!(first["state"], "completed", "{first}");
        // A chat that was stopped under a version that still stored Claude Code's sentence
        // about the stop. It keeps the sentence.
        let reference = binding.session_ref().unwrap();
        crate::runner::KEEPS_STOPPED_REPLIES
            .lock()
            .unwrap()
            .insert(reference.clone());
        let run = rig
            .start_run(
                &binding,
                json!({"prompt": "[[script:cc-hold]] start long", "send_id": "hold"}),
            )
            .await;
        rig.wait_for_request("start long").await;
        rig.wait_started(&binding, "hold").await;
        rig.call(&binding, "run.cancel", json!({"run_id": run}))
            .await;
        let cancelled = settle(&rig.runner, &binding, &run, 120).await;
        rig.release("release-hold");
        assert_eq!(cancelled["state"], "cancelled", "{cancelled}");
        let after = rig
            .turn(
                &binding,
                json!({"prompt": "[[script:plain]] after the stop", "send_id": "after"}),
            )
            .await;
        assert_eq!(after["state"], "completed", "{after}");
        crate::runner::KEEPS_STOPPED_REPLIES
            .lock()
            .unwrap()
            .remove(&reference);
        let read = rig
            .call(
                &binding,
                "session.read",
                json!({"from_ordinal": 1, "limit": 100, "include_display_facts": true}),
            )
            .await;
        let marked = read["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| {
                entry["host_parts"]
                    .as_array()
                    .is_some_and(|parts| !parts.is_empty())
            })
            .unwrap_or_else(|| panic!("no interrupt fact: {read}"));
        let page = rig
            .call(
                &provider(&binding),
                "session.entries",
                json!({"select": {"by": "mids", "mids": [marked["mid"]]}, "detail": "full"}),
            )
            .await;
        let compact = &page["entries"][0];
        assert_eq!(compact["mid"], marked["mid"]);
        if declares {
            assert_eq!(compact["host_parts"], marked["host_parts"]);
            record(&rig, "claude-code-entries.json", &page);
            rig.runner.compaction_notify(&reference).await.unwrap();
            let calls = mc.calls_to("compaction.notice");
            let notice = calls
                .iter()
                .rev()
                .find(|call| {
                    call["params"]["entries"].as_array().is_some_and(|entries| {
                        entries.iter().any(|entry| {
                            entry["mid"] == marked["mid"]
                                && entry["host_parts"] == marked["host_parts"]
                        })
                    })
                })
                .unwrap_or_else(|| panic!("no interrupt notice: {calls:?}"));
            record(&rig, "claude-code-notice.json", &notice["params"]);
        } else {
            assert!(compact.get("host_parts").is_none(), "{compact}");
        }
        // Each isolated CLI home creates its own device id. Replace only that value
        // in the raw body; every other request byte, including JSON key order, stays.
        requests.push(
            raw_bodies(&rig)
                .into_iter()
                .map(|body| {
                    let parsed: Value = serde_json::from_str(&body).unwrap();
                    let identity: Value =
                        serde_json::from_str(parsed["metadata"]["user_id"].as_str().unwrap())
                            .unwrap();
                    let device = identity["device_id"].as_str().unwrap();
                    assert_eq!(body.matches(device).count(), 1);
                    body.replace(device, "sample-device")
                })
                .collect::<Vec<_>>(),
        );
        drop(gateway);
    }
    assert_eq!(
        requests[0], requests[1],
        "the host-fact capability changed request bytes"
    );
}

fn record(rig: &Rig, name: &str, value: &Value) {
    let Some(folder) = std::env::var_os("THALAMUS_HOST_ROWS_RECORD_DIR") else {
        return;
    };
    let repo = std::path::Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../thalamus-harness-module"
    ))
    .parent()
    .unwrap()
    .parent()
    .unwrap();
    let mut text = serde_json::to_string_pretty(value).unwrap() + "\n";
    text = text
        .replace(rig.root.to_str().unwrap(), "/scratch")
        .replace(repo.to_str().unwrap(), "/repo");
    for key in ["USER", "LOGNAME", "USERNAME", "HOSTNAME"] {
        if let Ok(value) = std::env::var(key) {
            if !value.is_empty() {
                text = text
                    .replace(&format!("/{value}/"), "/sample/")
                    .replace(&format!("{value}@"), "sample@");
                if key == "HOSTNAME" {
                    text = text.replace(&value, "sample-host");
                }
            }
        }
    }
    assert!(
        !text.contains("/Users/") && !text.contains("/var/folders") && !text.contains('@'),
        "private data in {name}"
    );
    let dir = repo.join(folder);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join(name), text).unwrap();
}
