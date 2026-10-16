use super::*;
use thalamus_core::{
    hook_cut::{CutJournal, CutRecord},
    mid::cc_step_state::SourceMessage,
};

async fn issue_tagged_cut(rig: &Rig) -> (Vec<SourceMessage>, CutRecord) {
    let history = r#"[{"role":"user","content":"a"},{"role":"assistant","content":"b"},{"role":"user","content":"c"}]"#;
    assert!(rig.turn(history).await.starts_with("HTTP/1.1 200"));
    completion_tests::completed(rig).await;
    let sources = rig.sources().await;
    let records = rig.hook_records().await;
    assert_ne!(
        records
            .iter()
            .find(|record| record.fence.source_mid == sources[2].mid)
            .unwrap()
            .served
            .as_ref()
            .unwrap()
            .bytes
            .as_bytes(),
        sources[2].ingest
    );
    rig.mc.push(StepScript::Cut { end: 1 });
    let response = rig.post("/thalamus/v1/compaction-cut", &serde_json::to_vec(&json!({
        "protocol_version": 2, "session_id": "step-session", "agent_id": null,
        "trigger": "manual",
        "messages": [
            {"role":"user","text":"a","tool_use_ids":[],"tool_result_ids":[],"handle":"h0"},
            {"role":"assistant","text":"b","tool_use_ids":[],"tool_result_ids":[],"handle":"h1"},
            {"role":"user","text":"c","tool_use_ids":[],"tool_result_ids":[],"handle":"h2"}
        ]
    })).unwrap()).await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    let record: CutRecord = serde_json::from_value(rig.cut_record().await).unwrap();
    assert_eq!(record.kept, sources[2..]);
    (sources, record)
}

#[tokio::test]
async fn tagged_hook_cut_recovers_original_tail_after_restart() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let first = rig().await;
        let (sources, issued) = issue_tagged_cut(&first).await;
        let records = first.hook_records().await;
        let (dir, mc) = descent_tests::shutdown(first).await;
        mc.hooks.lock().unwrap().clear();
        let restarted = rig_in_dir(dir, bundle(), mc).await;
        let response = restarted
            .turn(r#"[{"role":"user","content":"summary"},{"role":"user","content":"c"}]"#)
            .await;
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        let recovered: CutRecord = serde_json::from_value(restarted.cut_record().await).unwrap();
        assert!(recovered.applied);
        assert_eq!(recovered.kept, issued.kept);
        assert_eq!(restarted.sources().await, sources);
        assert!(
            restarted.mc.hooks.lock().unwrap().is_empty(),
            "kept messages never re-hook"
        );
        assert_eq!(restarted.hook_records().await, records);
        let forwarded =
            crate::cc_step_codec::ingest_request(restarted.forwarded_raw()[0].as_bytes()).unwrap();
        let served = records
            .iter()
            .find(|record| record.fence.source_mid == sources[2].mid)
            .unwrap()
            .served
            .as_ref()
            .unwrap();
        assert_eq!(forwarded[1].raw().get(), served.bytes);
    })
    .await
    .expect("tagged cut restart completed");
}

#[tokio::test]
async fn tagged_served_tail_is_not_an_installed_hook_head() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let rig = rig().await;
        let (sources, _) = issue_tagged_cut(&rig).await;
        let records = rig.hook_records().await;
        let served = records
            .iter()
            .find(|record| record.fence.source_mid == sources[2].mid)
            .unwrap()
            .served
            .as_ref()
            .unwrap();
        let mut observed = vec![br#"{"role":"user","content":"summary"}"#.to_vec()];
        observed.push(served.bytes.as_bytes().to_vec());
        let held = completion_tests::held(&rig).await;
        let journal = CutJournal::from_shared(rig.mids.shared_store()).unwrap();
        let (installed, _) = journal.recover(&held.actor(), &observed).unwrap();
        assert!(
            installed.is_none(),
            "tagged served bytes are not the original kept transcript"
        );
        assert!(!journal.load(&held.actor()).unwrap().unwrap().applied);
        observed.pop();
        observed.push(sources[2].ingest.clone());
        assert!(journal
            .recover(&held.actor(), &observed)
            .unwrap()
            .0
            .is_some());
    })
    .await
    .expect("kept-tail recognition completed");
}

#[tokio::test]
async fn served_wire_message_admits_its_own_identity_not_original_mid() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let rig = rig().await;
        let original = r#"{"role":"user","content":"hello"}"#;
        assert!(rig
            .turn(&format!("[{original}]"))
            .await
            .starts_with("HTTP/1.1 200"));
        completion_tests::completed(&rig).await;
        let source = rig.sources().await.remove(0);
        let served = rig.hook_records().await.remove(0).served.unwrap().bytes;
        assert!(!super::super::source::same_source(
            &source.ingest,
            served.as_bytes()
        ));
        assert!(rig
            .turn(&format!("[{served}]"))
            .await
            .starts_with("HTTP/1.1 200"));
        let admitted = rig.sources().await.remove(0);
        assert_eq!(admitted.ingest, served.as_bytes());
        let expected = SourceMessage::native(
            admitted.ordinal,
            served.into_bytes(),
            admitted.provenance.clone(),
        );
        assert_eq!(admitted.mid, expected.mid);
        assert_ne!(admitted.mid, source.mid);
    })
    .await
    .expect("served-wire admission completed");
}

#[tokio::test]
async fn declare_and_setup_name_magic_context_as_compaction_owner() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let rig = rig().await;
        assert!(rig
            .turn(r#"[{"role":"user","content":"hello"}]"#)
            .await
            .starts_with("HTTP/1.1 200"));
        let composition = json!({"compaction": {"provider": "magic-context"}});
        let declarations = rig.mc.declares.lock().unwrap();
        assert_eq!(declarations.len(), 1);
        assert_eq!(declarations[0]["composition"], composition);
        let setups = rig.mc.setup_requests.lock().unwrap();
        assert_eq!(setups.len(), 1);
        assert_eq!(setups[0]["composition"], composition);
    })
    .await
    .expect("single-provider declaration and setup completed");
}

async fn proxy_status(rig: &Rig) -> Value {
    let status = Arc::new(crate::tests::status_with_storage(None));
    *status.store_guard.lock().unwrap() = Some(Arc::clone(&rig.mids));
    *status.step_stats.lock().unwrap() = Some(Arc::clone(&rig.inner.step_stats));
    let reply = crate::tests::management_frame(&status, 7, json!({"method":"proxy.status"})).await;
    let value: Value = serde_json::from_slice(&reply.body).unwrap();
    value["result"]["cc_step"].clone()
}

#[tokio::test]
async fn proxy_status_reads_tagged_refusal_and_unserved_lineage_counts() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let rig = rig().await;
        assert!(rig
            .turn(r#"[{"role":"user","content":"hello"}]"#)
            .await
            .starts_with("HTTP/1.1 200"));
        completion_tests::completed(&rig).await;
        rig.mc.hook_ops.lock().unwrap().insert(
            "pre_user".into(),
            json!([{"op":"append","block":0,"text":"no"}]),
        );
        rig.mc.refuse_unavailable.store(true, Ordering::SeqCst);
        rig.mc.push(StepScript::ModuleError("store_unavailable"));
        rig.provider.statuses.lock().unwrap().push_back(0);
        let response = rig
            .turn(r#"[{"role":"user","content":"hello"},{"role":"user","content":"next"}]"#)
            .await;
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        completion_tests::completed(&rig).await;
        let held = completion_tests::held(&rig).await;
        let lineage = held.actor().lineage_id();
        drop(held);
        let status = proxy_status(&rig).await;
        assert_eq!(status["completion_counts_scope"], "current_boot_retained");
        let counts = &status["lineages"][lineage];
        assert_eq!(counts["served_through_ordinal"], 0);
        assert_eq!(counts["unserved_subjects"], 1);
        assert_eq!(counts["unavailable_messages"], 1);
        assert_eq!(
            counts["applicator_refusals_by_reason"],
            json!({"applicator_refused:append":1})
        );
        assert_eq!(counts["completions_observed"], 2);
        assert_eq!(
            counts["unclean_completions_by_reason"],
            json!({"unsupported_media_type":1})
        );
        let records = rig.hook_records().await;
        assert_eq!(
            records
                .iter()
                .filter(|record| matches!(
                    record.answer.as_ref().unwrap().outcome,
                    thalamus_core::mid::cc_step_state::MessageOutcome::Applied(_)
                ))
                .count(),
            1
        );
    })
    .await
    .expect("lineage status run completed");
}

#[tokio::test]
async fn completion_detector_reasons_are_counted_per_lineage() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let stop = b"event: message_stop\ndata: {}\n\n".as_slice();
        type Case<'a> = (
            Option<u16>,
            &'a str,
            &'a str,
            &'a [u8],
            bool,
            Option<&'a str>,
        );
        let cases: Vec<Case<'_>> = vec![
            (None, "", "", b"", false, Some("failed_before_headers")),
            (
                Some(200),
                "text/event-stream",
                "",
                stop,
                false,
                Some("transport_error"),
            ),
            (
                Some(503),
                "text/event-stream",
                "",
                stop,
                true,
                Some("http_status"),
            ),
            (
                Some(200),
                "text/event-stream",
                "br",
                stop,
                true,
                Some("unsupported_encoding"),
            ),
            (
                Some(200),
                "text/event-stream",
                "gzip",
                b"bad gzip",
                true,
                Some("decode_failure"),
            ),
            (
                Some(200),
                "text/plain",
                "",
                b"ok",
                true,
                Some("unsupported_media_type"),
            ),
            (
                Some(200),
                "text/event-stream",
                "",
                b"",
                true,
                Some("empty_body"),
            ),
            (
                Some(200),
                "text/event-stream",
                "",
                b"event: error\ndata: {}\n\nevent: message_stop\ndata: {}\n\n",
                true,
                Some("error_event"),
            ),
            (
                Some(200),
                "text/event-stream",
                "",
                b"event: message_start\ndata: {}\n\n",
                true,
                Some("missing_message_stop"),
            ),
            (
                Some(200),
                "application/json",
                "",
                b"{}",
                true,
                Some("invalid_json_message"),
            ),
            (Some(200), "text/event-stream", "", stop, true, None),
        ];
        for (status, media_type, encoding, bytes, eof, expected) in cases {
            let rig = rig().await;
            let mut result =
                super::super::turn::apply(&rig.inner, &completion_tests::input()).await;
            let mut dispatch = result
                .dispatch_observer
                .take()
                .expect("completion dispatch");
            let sink = dispatch.0.take_completion().expect("completion sink");
            drop(dispatch);
            let mut observed =
                thalamus_core::proxy::observe_completion(sink, "step-session".into());
            if let Some(status) = status {
                observed.0.after_headers(
                    status,
                    &[
                        ("content-type".into(), media_type.into()),
                        (
                            "content-encoding".into(),
                            if encoding.is_empty() {
                                "identity"
                            } else {
                                encoding
                            }
                            .into(),
                        ),
                    ],
                );
                observed.0.record_delivery(bytes);
            }
            observed.0.finish(eof);
            observed.0.finish(eof);
            drop(observed);
            completion_tests::completed(&rig).await;
            let lineage = completion_tests::held(&rig).await.actor().lineage_id();
            let status = proxy_status(&rig).await;
            let counts = &status["lineages"][lineage];
            assert_eq!(counts["completions_observed"], 1, "{expected:?}");
            let expected_counts = expected.map_or_else(|| json!({}), |reason| json!({reason:1}));
            assert_eq!(
                counts["unclean_completions_by_reason"], expected_counts,
                "{expected:?}"
            );
        }
    })
    .await
    .expect("completion reason table completed");
}

#[tokio::test]
async fn proxy_status_aggregates_large_served_records() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let rig = rig().await;
        let original = json!({"role":"user","content":"hello"});
        assert!(rig
            .turn(&json!([original.clone()]).to_string())
            .await
            .starts_with("HTTP/1.1 200"));
        completion_tests::completed(&rig).await;
        let mut first = rig.hook_records().await.remove(0);
        rig.mc.hook_ops.lock().unwrap().insert(
            "pre_user".into(),
            json!([{"op":"append","block":0,"text":"no"}]),
        );
        rig.mc.push(StepScript::ModuleError("store_unavailable"));
        let history = json!([original,
            {"role":"user","content":"a"},
            {"role":"user","content":"b"},
            {"role":"user","content":"c"},
        ])
        .to_string();
        let response = rig.turn(&history).await;
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        completion_tests::completed(&rig).await;
        // Enlarge the saved payload after dispatch so the fixture does not trip
        // provider context limits.
        first.served = Some(thalamus_core::mid::cc_step_state::ServedMessage::new(
            &first.fence.source_mid,
            json!({"role":"user","content":"x".repeat(1024 * 1024)}).to_string(),
        ));
        assert!(first.served.as_ref().unwrap().bytes.len() >= 1024 * 1024);
        replace_step_record(&rig, &first);
        let records = rig.hook_records().await;
        assert_eq!(records.len(), 4);
        let refused = records
            .iter()
            .find(|record| record.fence.source_mid != first.fence.source_mid)
            .unwrap();
        let encoded = serde_json::to_value(refused).unwrap();
        assert_eq!(
            encoded["answer"]["outcome"]["Unavailable"]["reason"],
            "applicator_refused:append"
        );
        let lineage = completion_tests::held(&rig).await.actor().lineage_id();
        let status = proxy_status(&rig).await;
        let counts = &status["lineages"][lineage];
        assert_eq!(counts["served_through_ordinal"], 3);
        assert_eq!(counts["unserved_subjects"], 1);
        assert_eq!(counts["unavailable_messages"], 3);
        assert_eq!(
            counts["applicator_refusals_by_reason"],
            json!({"applicator_refused:append":3})
        );
        assert_eq!(counts["completions_observed"], 2);
        assert_eq!(counts["unclean_completions_by_reason"], json!({}));
        assert!(serde_json::to_vec(&status).unwrap().len() < 4096);
    })
    .await
    .expect("large-record status run completed");
}

#[tokio::test]
async fn proxy_status_reads_live_served_verification_cache_gauges() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let rig = rig().await;
        let empty = json!({"entries":0,"retained_bytes":0,"budget_bytes":256 * 1024 * 1024});
        assert_eq!(proxy_status(&rig).await["served_verification_cache"], empty);
        let history = r#"[{"role":"user","content":"hello"},{"role":"user","content":"next"}]"#;
        assert!(rig.turn(history).await.starts_with("HTTP/1.1 200"));
        completion_tests::completed(&rig).await;
        let records = rig.hook_records().await;
        assert_eq!(records.len(), 2);
        let bytes: usize = records
            .iter()
            .map(|record| record.served.as_ref().unwrap().bytes.len())
            .sum();
        assert!(bytes > 0);
        let status = proxy_status(&rig).await;
        assert_eq!(
            status["served_verification_cache"],
            json!({
                "entries":2,"retained_bytes":bytes,"budget_bytes":256 * 1024 * 1024,
            })
        );
        rig.inner.verified_served.lock().unwrap().clear();
        assert_eq!(proxy_status(&rig).await["served_verification_cache"], empty);
    })
    .await
    .expect("served verification gauges completed");
}
