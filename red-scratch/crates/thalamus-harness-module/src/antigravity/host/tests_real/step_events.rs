//! Antigravity: each model request whose reply the agent stored has a step event and puts
//! its size on the next compaction notice, both with the provider's own counts.
use super::*;
use cortexkit_role_llm_runner::step_events::{decode_step_finished, StepFinished};

/// The step events queued so far.
async fn events(publisher: &crate::session_events::Publisher) -> Vec<(StepFinished, String)> {
    publisher
        .pending_for_test(0)
        .await
        .into_iter()
        .filter_map(|notice| {
            let subject = notice.subject_for("acme", crate::MODULE_ID).unwrap();
            let event = decode_step_finished(&subject, notice.body.as_bytes()).ok()?;
            Some((event, notice.body.clone()))
        })
        .collect()
}

/// The billing rows of the run's planner requests, oldest first, as (attempt id, counts).
fn billed(module: &Module, run: &str) -> Vec<(String, Value)> {
    let payer = module.runner.payer().unwrap();
    payer
        .store()
        .with_read(|db| {
            let mut rows = db.prepare(
                "SELECT attempt_id, usage_json FROM payer_record
                 WHERE harness=?1 AND run_id=?2 AND request_kind='main' ORDER BY rowid",
            )?;
            let rows = rows.query_map([crate::antigravity::HARNESS, run], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap()
        .into_iter()
        .map(|(id, usage)| (id, serde_json::from_str(&usage).unwrap()))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_reports_each_step_and_the_prompt_size_of_the_newest() {
    let rig = Rig::new();
    let module = rig.start().await;
    let mc = Arc::new(crate::runner::test_providers::Mc::default());
    crate::runner::test_providers::attach_to_runner(&module.runner, &rig.store, &mc);
    let publisher = crate::session_events::Publisher::open(
        rig.store.clone(),
        &crate::health::Health::default(),
    )
    .unwrap();
    module.runner.set_step_publisher(publisher.clone());
    let binding = rig.binding();
    let mut managed = plan();
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});

    let mut told = 0;
    // The second prompt's request reports more tokens than the gateway lets the agent see.
    for (id, prompt, tokens) in [
        ("first", "ANTIGRAVITY_TOOL_CASE", 23),
        ("second", "ANTIGRAVITY_REPORTS_300K", 300_000),
    ] {
        let run = module
            .start_run_planned(&binding, id, prompt, managed.clone())
            .await;
        let status = settle(&module.runner, &binding, &run, 45).await;
        assert_eq!(status["state"], "completed", "{id}: {status}");
        let run = run.as_str().unwrap();
        let billed = billed(&module, run);
        let all = events(&publisher).await;
        let steps = &all[told..];
        told = all.len();
        assert!(!steps.is_empty());
        assert_eq!(steps.len(), billed.len(), "{steps:?} {billed:?}");
        for ((event, body), (attempt, counts)) in steps.iter().zip(&billed) {
            eprintln!(
                "STEP_SAMPLE {}",
                json!({"event": serde_json::from_str::<Value>(body).unwrap(), "attempt_id": attempt, "usage_json": counts})
            );
            assert_eq!(event.harness, crate::antigravity::HARNESS);
            assert_eq!(event.harness_step_ref.as_deref(), Some(attempt.as_str()));
            assert_eq!(event.run_id, run);
            assert_eq!(event.terminal_status, "completed");
            assert_eq!(
                (event.provider.as_str(), event.model.as_str()),
                ("google", AGENT_MODEL)
            );
            assert_eq!(event.input_tokens, counts["usage"]["input_tokens"].as_u64());
            assert_eq!(event.input_tokens, Some(tokens - 3));
            assert_eq!(event.cached_input_tokens, Some(3));
            assert_eq!(event.output_tokens, Some(5));
            assert!(event.started_at_ms <= event.finished_at_ms);
            assert_eq!(event.view_version, Some(0));
            assert!(event.tools_digest.is_some() && event.system_digest.is_some());
        }

        // The notice that tells the provider of the newest reply carries the size.
        let reference = binding.session_ref().unwrap();
        let conditions = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                module.runner.drain_compaction_notices(&reference).await;
                let newest = mc
                    .calls_to("compaction.notice")
                    .last()
                    .map(|call| call["params"]["conditions"].clone())
                    .unwrap_or_default();
                if newest["last_prompt_tokens"] == tokens {
                    return newest;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "no notice with {tokens}: {:?}",
                mc.calls_to("compaction.notice").last()
            )
        });
        eprintln!("NOTICE_CONDITIONS {conditions}");
        for size in ["system_tokens", "tools_tokens"] {
            assert!(
                conditions[size]["count"].as_u64() > Some(0),
                "{size}: {conditions}"
            );
        }
    }
    module.stop().await;
}
