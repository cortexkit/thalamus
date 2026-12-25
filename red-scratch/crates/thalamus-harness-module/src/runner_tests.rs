//! The runner's tests that need the harness module itself: a real host or its fake,
//! the real content adapters, `wire`, or the module's health report. The runner crate
//! (`thalamus-harness-runner`) can't reach any of those, so these files stay here and
//! reach the runner through its `test-support` items. Each keeps the file name it had
//! beside the runner code it tests.
#[cfg(target_os = "linux")]
#[path = "agent_data/receive/memory_tests.rs"]
mod agent_data_receive_memory_tests;
#[path = "agent_data/receive/tests.rs"]
mod agent_data_receive_tests;
#[path = "engram_catalog_tests.rs"]
mod engram_catalog_tests;
#[path = "fact_events/tests.rs"]
mod fact_events_tests;
#[path = "head_tools/durable_tests.rs"]
mod head_tools_durable_tests;
#[path = "head_tools/tests.rs"]
mod head_tools_tests;
#[path = "native_tools/late_bus_module_tests.rs"]
mod native_tools_late_bus_module_tests;
#[path = "payer/tests.rs"]
mod payer_tests;
#[path = "removals_tests.rs"]
mod removals_tests;
#[path = "runner/agent_data/module_tests.rs"]
mod runner_agent_data_module_tests;
#[path = "runner/attachments_tests.rs"]
mod runner_attachments_tests;
#[path = "runner/billing/tests.rs"]
mod runner_billing_tests;
#[path = "runner/compaction/host_rows_tests.rs"]
mod runner_compaction_host_rows_tests;
#[path = "runner/compaction/number_fill_tests/pages.rs"]
mod runner_compaction_number_fill_tests_pages;
#[path = "runner/compaction/numbers_tests.rs"]
mod runner_compaction_numbers_tests;
#[path = "runner/compaction/waits_tests.rs"]
mod runner_compaction_waits_tests;
#[path = "runner/compaction/wire_tests.rs"]
mod runner_compaction_wire_tests;
#[path = "runner/daemon_upgrade_tests.rs"]
pub(crate) mod runner_daemon_upgrade_tests;
#[path = "runner/export/calls_tests.rs"]
mod runner_export_calls_tests;
#[path = "runner/fork/tools/tests.rs"]
mod runner_fork_tools_tests;
#[path = "runner/harness_move/tests.rs"]
mod runner_harness_move_tests;
#[path = "runner/host_retry/tests/replay.rs"]
mod runner_host_retry_tests_replay;
#[path = "runner/import/install_tests.rs"]
pub(crate) mod runner_import_install_tests;
#[path = "runner/import/list_opencode2_tests.rs"]
mod runner_import_list_opencode2_tests;
#[path = "runner/import/list_pi_tests.rs"]
mod runner_import_list_pi_tests;
#[cfg(feature = "test-support")]
#[path = "runner/import/tests_samples.rs"]
mod runner_import_tests_samples;
#[path = "runner/import/view_module_tests.rs"]
mod runner_import_view_module_tests;
#[path = "runner/restored/tests.rs"]
mod runner_restored_tests;
#[path = "runner/routing_tests.rs"]
mod runner_routing_tests;
#[path = "runner/serves/tests.rs"]
mod runner_serves_tests;
#[path = "runner/spend_check/tests.rs"]
mod runner_spend_check_tests;
#[path = "runner/tests_step_events.rs"]
mod runner_step_events_tests;
#[path = "runner/store/entry_codec/anthropic_tests.rs"]
mod runner_store_entry_codec_anthropic_tests;
#[path = "runner/store/entry_codec/opencode2_tests.rs"]
mod runner_store_entry_codec_opencode2_tests;
#[path = "runner/store/harness_content_tests.rs"]
mod runner_store_harness_content_tests;
#[path = "runner/store/payer_queue_tests.rs"]
mod runner_store_payer_queue_tests;
#[path = "runner/store/refusal_health/tests.rs"]
mod runner_store_refusal_health_tests;
#[path = "runner/tests_adopt_speed.rs"]
mod runner_tests_adopt_speed;
#[path = "runner/tests_attachments.rs"]
mod runner_tests_attachments;
#[path = "runner/tests_body_reads.rs"]
pub(crate) mod runner_tests_body_reads;
#[path = "runner/tests_call_yield.rs"]
pub(crate) mod runner_tests_call_yield;
#[path = "runner/tests_held_calls.rs"]
pub(crate) mod runner_tests_held_calls;
#[path = "runner/tests_held_withdrawn.rs"]
mod runner_tests_held_ends_withdrawn;
#[path = "runner/tests_held_hosts.rs"]
mod runner_tests_held_hosts;
#[path = "runner/tests_length_refusal.rs"]
mod runner_tests_length_refusal;
#[path = "runner/tests/lost_updates_pi.rs"]
mod runner_tests_lost_updates_pi;
#[path = "runner/tests_media_refs.rs"]
mod runner_tests_media_refs_reads;
#[path = "runner/tests_move_rides.rs"]
mod runner_tests_move_rides;
#[path = "runner/tests_moved_rows.rs"]
mod runner_tests_moved_rows;
#[path = "runner/tests_not_delivered.rs"]
mod runner_tests_not_delivered_tests;
#[path = "runner/tests_plan_view.rs"]
mod runner_tests_plan_view_tests;
#[path = "runner/tests_promote.rs"]
mod runner_tests_promote_tests;
#[path = "runner/tests_recovery.rs"]
mod runner_tests_recovery;
#[path = "runner/tests_retention.rs"]
mod runner_tests_retention_tests;
#[path = "runner/tests_sweep_cost_module.rs"]
mod runner_tests_sweep_cost_module;
#[path = "runner/tests_temperature.rs"]
mod runner_tests_temperature;
#[path = "runner/tests_turn_notes.rs"]
mod runner_tests_turn_notes;
#[path = "runner/tests_pi_rows.rs"]
mod runner_window_ingest_pi_rows_tests;
#[path = "session_events/module_tests.rs"]
mod session_events_module_tests;
#[path = "store_schema/tests.rs"]
mod store_schema_tests;

/// Reply `mid` of run `run` was stopped, and `events` is what a live reader got: right before
/// the run's end it is told once to drop the words, and it never hears that the reply finished.
pub(crate) fn assert_withdrawn_before_its_end(
    events: &[serde_json::Value],
    run: &serde_json::Value,
    mid: &str,
) {
    let end = events
        .iter()
        .position(|event| event["type"] == "run_finished" && event["run_id"] == *run)
        .expect("the run's end was announced");
    let resets: Vec<_> = (0..events.len())
        .filter(|at| events[*at]["type"] == "display_reset")
        .collect();
    assert_eq!(resets, [end - 1], "{events:#?}");
    let mut finished = events
        .iter()
        .filter(|event| event["type"] == "message_finished");
    assert!(finished.all(|event| event["mid"] != mid), "{events:#?}");
}
