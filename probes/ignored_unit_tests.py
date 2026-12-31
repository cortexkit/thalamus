#!/usr/bin/env python3
"""Require a register entry for ignored unit and conformance live tests.

The workspace verifies itself with two commands, and between them is a gap the
shape of exactly one thing:

    cargo test --workspace --lib --bins        unit tests, ignored ones SKIPPED
    cargo nextest run -E 'kind(test)' --run-ignored=all    tests/ only

The first skips anything marked ignored. The second runs ignored tests, but
`kind(test)` selects integration targets under tests/ and never lib or bins. So
a test marked ignored inside lib or bins is run by NEITHER command, and the
`--run-ignored=all` sitting in plain view makes it look covered.

Every registered exception below is deliberate: it needs a local capture corpus,
a pinned third-party executable, or a release-mode measurement. Corpus and host
tests fail loudly when their required inputs are absent. Their names are listed below.
They are not the problem. The problem is the next one, added for an ordinary
reason -- a slow test, a flaky one, one parked mid-refactor -- which will report
nothing forever while appearing to be part of the suite.

The register covers workspace lib and bin targets and the standalone runner
conformance crate's `live` integration target. This check refuses an ignored
test in those targets unless it has an entry with a reason.

Some tests exist only when the module is built with its `test-support` feature.
A listing without the feature can't show them, so the workspace is listed once
without it and once with it. Listing runs no test.

Exit codes:
    0  every ignored test is registered and every registered test is still listed
    1  an ignored test is unregistered, or a registered test vanished from the listing
    2  the check could not run, or could not prove itself able to see anything
"""

from __future__ import annotations

import re
import subprocess
import sys

# nextest colourises test names when it believes something is watching, and it
# believes that on CI even though the output is piped. The escapes land inside
# the name, so a literal comparison matches nothing and every known test reads
# as newly unlisted and newly departed at once -- which is how this first ran.
# Asking it not to colourise is the fix; stripping as well covers a version that
# colourises anyway, since the failure is silent in the direction of alarm.
ANSI = re.compile(r"\x1b\[[0-9;]*m")

# Ignored lib/bins tests that are known to need the local capture corpus. Each
# reads a directory named by an environment variable and fails when it is
# absent, so none can pass without the evidence it claims to check.
CORPUS_REPLAYS: set[str] = set()

# This writes a private store read by a test executable built from a pinned runner.
LOCAL_ROLLBACK_PROBES = {
    # Run crates/thalamus-harness-module/tests/tool_version_downgrade/run.sh.
    "thalamus-harness-module harness_versions::tests::the_next_list_is_offered_whole",
    "thalamus-harness-module runner_tests::head_tools_tests::tool_version_tests::write_store_for_tool_version_downgrade",
}

# Writes the Linux handoff bundle and checks it against a separately built release binary.
LOCAL_RESTORE_TRIALS = {
    "thalamus-harness-module restore_install::trial_tests::record_the_whole_computer_restore_trial",
}

# Ignored lib tests that drive a real third-party program CI doesn't install. Each reads
# the program's path from an environment variable and fails when it is absent; they are
# run by hand on a machine that has the program, and their fake-backed siblings are the
# CI gate. Kept apart from CORPUS_REPLAYS because what they need is different.
LOCAL_HOST_BINARY = {
    "thalamus-harness-module runner::tests_claude_code_real::through_a_proxy::real_claude_code_a_chat_goes_through_the_computers_proxy",
    "thalamus-harness-module antigravity::host::tests_real::through_a_proxy::real_antigravity_a_chat_goes_through_the_computers_proxy",
    "thalamus-harness-module runner::tests_opencode2_real::through_a_proxy::real_opencode2_a_chat_goes_through_the_computers_proxy",
    "thalamus-harness-module runner::tests_opencode2_real::through_a_proxy::real_opencode2_a_proxy_that_refuses_ends_the_run_with_its_code",
    "thalamus-harness-module pi_hosted::tests::real::through_a_proxy::real_pi_a_chat_goes_through_the_computers_proxy",
    "thalamus-harness-module pi_hosted::tests::real::through_a_proxy::real_pi_a_proxy_that_refuses_ends_the_run_with_its_code",
    "thalamus-harness-module personal::installed::check::tests::real_opencode_loads_the_personal_folder_and_passes_check",
    "thalamus-harness-module personal::installed::check::tests::real_pi_loads_the_personal_folder_and_passes_check",
    "thalamus-harness-module antigravity::host::tests_real::idle_stop::real_antigravity_a_long_idle_chat_goes_on_soon_after_its_agent_stopped",
    "thalamus-harness-module antigravity::host::tests_real::parity::quiet_call::real_antigravity_a_long_call_costs_few_reads_and_its_answer_shows_at_once",
    "thalamus-harness-module runner::tests_claude_code_real::idle_stop::real_claude_code_a_long_idle_chat_goes_on_soon_after_its_process_stopped",
    "thalamus-harness-module runner::tests_opencode2_real::harness_move_border::packaged::real_harness_move_after_a_border_from_a_stopped_antigravity",
    "thalamus-harness-module antigravity::host::tests_real::restart::real_antigravity_a_power_loss_starts_no_agent_before_the_next_message",
    "thalamus-harness-module antigravity::host::tests_real::restart::real_antigravity_a_run_cut_by_a_power_loss_goes_on",
    # Downloads both programs from their publishers. Run it on each system before a release.
    "thalamus-harness-module harness_ops::public_list_tests::a_new_computer_installs_from_the_public_list",
    "thalamus-harness-module harness_ops::tests::opencode_real::real_opencode2_loads_the_four_installed_sign_in_plugins",
    "thalamus-harness-module antigravity::host::tests_real::long_history::real_antigravity_a_long_chat_goes_on_under_a_view",
    "thalamus-harness-module antigravity::host::tests_real::long_history::real_antigravity_a_long_chat_goes_on_by_the_agents_own_checkpoint",
    "thalamus-harness-module antigravity::host::tests_real::outages::real_antigravity_says_that_it_waits_for_google_and_goes_on",
    "thalamus-harness-module antigravity::host::tests_real::outages::real_antigravity_ends_a_refused_run_with_google_s_reason_and_goes_on",
    "thalamus-harness-module antigravity::host::tests_real::outages::real_antigravity_content_refusal_in_the_stream_ends_the_run_once",
    "thalamus-harness-module antigravity::host::tests_real::outages::real_antigravity_gives_up_on_google_with_a_reason",
    "thalamus-harness-module antigravity::host::tests_real::outages::real_antigravity_waits_for_a_late_first_word",
    "thalamus-harness-module antigravity::host::tests_real::account_wait::real_antigravity_waits_for_an_account_before_and_in_the_middle_of_a_turn",
    "thalamus-harness-module antigravity::host::tests_real::account_wait::real_antigravity_a_stop_ends_the_wait_for_an_account_at_once",
    "thalamus-harness-module antigravity::host::tests_real::account_wait::real_antigravity_plan_pause_resumes_the_request_after_a_tool",
    "thalamus-harness-module antigravity::host::tests_real::plain_feed::real_antigravity_keeps_the_plain_feed_for_a_reader_that_asks_for_no_order",
    # The host looks for its program: refused, installed from a loopback archive of the real
    # program, then replaced by the person's own copy and removed.
    "thalamus-harness-module antigravity::host::tests_real::installed::real_antigravity_chat_goes_on_once_it_is_installed_updated_and_removed",
    "thalamus-harness-module antigravity::host::tests_real::plain_feed::real_antigravity_takes_an_automatic_message_as_a_notice",
    "thalamus-harness-module antigravity::host::tests_real::process_tree::real_antigravity_leaves_no_process_behind",
    "thalamus-harness-module antigravity::host::tests_real::cancelled_call::real_antigravity_finishes_a_call_whose_tool_answers_nothing",
    "thalamus-harness-module antigravity::host::tests_real::cancelled_call::real_antigravity_goes_on_after_a_turn_stopped_during_a_call",
    "thalamus-harness-module antigravity::host::tests_real::steers::real_antigravity_a_steered_reminder_reads_as_its_modules_notice",
    "thalamus-harness-module antigravity::host::tests_real::steers::real_antigravity_a_steer_that_expired_during_the_tool_call_never_goes_in",
    "thalamus-harness-module antigravity::host::tests_real::steers::real_antigravity_a_steers_receipt_is_settled_before_the_model_reads_it",
    "thalamus-harness-module antigravity::host::tests_real::steers::real_antigravity_a_steer_does_not_hold_the_agents_retry",
    "thalamus-harness-module antigravity::host::tests_real::steers::real_antigravity_steer_joins_the_run_after_its_tool_call",
    "thalamus-harness-module antigravity::host::tests_real::steers::real_antigravity_two_steers_go_in_order_before_one_model_request",
    "thalamus-harness-module antigravity::host::tests_real::steers::real_antigravity_a_steer_can_be_steered_again",
    "thalamus-harness-module antigravity::host::tests_real::steers::real_antigravity_steers_during_the_last_answer_start_the_next_run",
    "thalamus-harness-module antigravity::host::tests_real::steers::real_antigravity_stop_between_cancel_and_prompt_ends_the_run",
    "thalamus-harness-module antigravity::host::tests_real::steers::real_antigravity_a_left_steer_no_agent_takes_reads_not_delivered",
    "thalamus-harness-module antigravity::host::tests_real::turn_receipt::real_antigravity_hold_wins_a_delayed_handover_then_wakes_one_turn",
    "thalamus-harness-module antigravity::host::tests_real::steers::real_antigravity_restart_between_cancel_and_prompt_sends_no_steer_twice",
    "thalamus-harness-module antigravity::host::tests_real::steers::real_antigravity_steer_under_a_view_with_emptied_steps",
    "thalamus-harness-module antigravity::host::tests_real::slash_words::real_antigravity_takes_words_after_a_slash_as_a_message",
    "thalamus-harness-module antigravity::host::tests_real::slash_words::real_antigravity_takes_words_after_a_slash_while_it_works",
    "thalamus-harness-module antigravity::host::tests_real::side_questions::real_antigravity_answers_a_side_question_during_a_tool_call",
    "thalamus-harness-module antigravity::host::tests_real::side_questions::real_antigravity_repeats_an_answer_in_the_form_a_fork_repeats_it",
    "thalamus-harness-module antigravity::host::tests_real::side_questions::real_antigravity_repeats_an_answer_alike_with_a_compaction_provider",
    "thalamus-harness-module antigravity::host::tests_real::thrown_away_reply::real_antigravity_goes_on_after_a_reply_it_threw_away",
    "thalamus-harness-module antigravity::host::tests_real::step_events::real_antigravity_reports_each_step_and_the_prompt_size_of_the_newest",
    "thalamus-harness-module antigravity::host::tests_real::compaction_resume::real_antigravity_completes_a_compaction_managed_turn_after_a_restart",
    "thalamus-harness-module antigravity::host::tests_real::early_checkpoint::real_antigravity_checkpoint_before_the_first_cut_keeps_every_message",
    "thalamus-harness-module antigravity::host::tests_real::kept_steps::real_antigravity_keeps_the_steps_it_empties_readable",
    "thalamus-harness-module antigravity::host::tests_real::pictures::real_antigravity_shows_the_pictures_of_people_and_tools",
    "thalamus-harness-module antigravity::host::tests_real::pictures::real_antigravity_gives_pictures_to_the_compaction_provider",
    "thalamus-harness-module antigravity::host::tests_real::neighbouring_steps::real_antigravity_takes_neighbouring_moved_prompts",
    "thalamus-harness-module antigravity::host::tests_real::neighbouring_steps::real_antigravity_joins_neighbouring_moved_replies",
    "thalamus-harness-module antigravity::host::tests_real::neighbouring_steps::real_antigravity_takes_moved_words_after_a_slash",
    "thalamus-harness-module antigravity::host::tests_real::notes::real_antigravity_call_yield_hands_back_a_waiting_call_for_a_persons_steer",
    "thalamus-harness-module antigravity::host::tests_real::notes::real_antigravity_a_held_call_waits_for_its_late_answer",
    "thalamus-harness-module antigravity::host::tests_real::notes::real_antigravity_a_message_lets_a_held_call_go",
    "thalamus-harness-module antigravity::host::tests_real::parity::send_limits::real_antigravity_a_sends_temperature_reaches_its_own_run_only",
    "thalamus-harness-module antigravity::host::tests_real::notes::real_antigravity_crash_neither_loses_nor_repeats_a_note",
    "thalamus-harness-module antigravity::host::tests_real::notes::real_antigravity_note_rides_a_plan_tools_result",
    "thalamus-harness-module antigravity::host::tests_real::notes::real_antigravity_a_rides_receipt_names_the_message_that_holds_the_result",
    "thalamus-harness-module antigravity::host::tests_real::notes::real_antigravity_note_without_room_and_a_persons_words_are_messages",
    "thalamus-harness-module antigravity::host::tests_real::notes::real_antigravity_notice_yield_hands_back_a_waiting_call_for_an_urgent_notice",
    "thalamus-harness-module antigravity::host::tests_real::pre_tool::real_antigravity_a_denied_and_a_rewritten_tool_call",
    "thalamus-harness-module antigravity::host::tests_real::message_hooks::real_antigravity_a_word_that_a_module_took_out_is_nowhere",
    "thalamus-harness-module antigravity::host::tests_real::message_hooks::real_antigravity_a_hook_taken_away_during_a_run_is_not_asked_after_a_restart",
    "thalamus-harness-module antigravity::host::tests_real::model_change::real_antigravity_goes_on_with_the_earlier_model_when_the_picked_one_refuses",
    "thalamus-harness-module antigravity::host::tests_real::model_change::real_antigravity_takes_a_picked_model_at_its_next_request",
    "thalamus-harness-module antigravity::host::tests_real::model_change::real_antigravity_takes_another_effort_at_its_next_request",
    "thalamus-harness-module antigravity::host::tests_real::post_tool::real_antigravity_a_secret_across_the_cut_is_hidden",
    "thalamus-harness-module antigravity::host::tests_real::post_tool::real_antigravity_the_note_names_the_file_with_the_whole_text",
    "thalamus-harness-module antigravity::host::tests_real::parity::real_antigravity_waiting_messages_are_withdrawn_and_promoted",
    "thalamus-harness-module antigravity::host::tests_real::parity::real_antigravity_a_message_the_turn_stopped_for_can_no_longer_be_withdrawn",
    "thalamus-harness-module antigravity::host::tests_real::parity::real_antigravity_an_interrupt_stops_the_turn_and_a_lost_agent_leaves_a_reason",
    "thalamus-harness-module antigravity::host::tests_real::parity::real_antigravity_a_message_waits_for_the_turn_it_stops",
    "thalamus-harness-module antigravity::host::tests_real::parity::real_antigravity_stop_all_stops_the_turn_its_call_and_the_provider",
    "thalamus-harness-module antigravity::host::tests_real::parity::erase::real_antigravity_a_released_chat_leaves_only_its_billing",
    "thalamus-harness-module antigravity::host::tests_real::parity::erase::real_antigravity_expired_and_moved_chats_leave_no_files",
    "thalamus-harness-module antigravity::host::tests_real::parity::facts::real_antigravity_rows_name_their_senders_ids_and_look",
    "thalamus-harness-module antigravity::host::tests_real::parity::facts::real_antigravity_live_words_are_the_stored_words",
    "thalamus-harness-module antigravity::host::tests_real::parity::limits::real_antigravity_a_run_ends_at_its_last_allowed_step",
    "thalamus-harness-module antigravity::host::tests_real::parity::limits::real_antigravity_a_run_says_why_its_answer_ended",
    "thalamus-harness-module antigravity::host::tests_real::parity::limits::real_antigravity_the_runner_reports_its_accounts_limits",
    "thalamus-harness-module antigravity::host::tests_real::parity::numbers::real_antigravity_a_calls_numbers_name_their_messages",
    "thalamus-harness-module antigravity::host::tests_real::parity::output_refs::real_antigravity_shows_the_output_that_a_reply_names",
    "thalamus-harness-module antigravity::host::tests_real::pictures::alone::real_antigravity_takes_a_photo_without_words",
    "thalamus-harness-module antigravity::host::tests_real::ordered_feed::real_antigravity_ordered_feed_drops_a_reply_the_agent_threw_away",
    "thalamus-harness-module antigravity::host::tests_real::ordered_feed::real_antigravity_ordered_feed_takes_a_reader_in_the_middle_of_a_reply",
    "thalamus-harness-module antigravity::host::tests_real::ordered_feed::real_antigravity_ordered_feed_keeps_the_models_order",
    "thalamus-harness-module antigravity::host::tests_real::parity::samples::real_antigravity_records_the_parity_samples",
    "thalamus-harness-module antigravity::host::tests_real::parity::send_limits::real_antigravity_a_chat_without_tools_offers_and_runs_none",
    "thalamus-harness-module antigravity::host::tests_real::parity::send_limits::real_antigravity_a_chat_without_tools_can_still_hand_in_its_output",
    "thalamus-harness-module antigravity::host::tests_real::parity::send_limits::real_antigravity_writes_a_chats_summary_itself",
    "thalamus-harness-module antigravity::host::tests_real::parity::send_limits::real_antigravity_no_reply_may_be_longer_than_the_send_allows",
    "thalamus-harness-module antigravity::host::tests_real::parity::send_limits::real_antigravity_keeps_a_reply_cut_at_its_limit",
    "thalamus-harness-module antigravity::host::tests_real::parity::send_limits::real_antigravity_asks_again_after_a_reply_cut_before_its_first_word",
    "thalamus-harness-module antigravity::host::tests_real::parity::wake_and_commands::real_antigravity_tells_the_wake_tag_a_reply_ends_with",
    "thalamus-harness-module antigravity::host::tests_real::parity::wake_and_commands::real_antigravity_a_persons_commands_leave_no_trace_in_the_chat",
    "thalamus-harness-module antigravity::host::tests_real::parity::words::real_antigravity_records_two_turns_for_a_reader",
    "thalamus-harness-module antigravity::host::tests_real::parity::words::real_antigravity_thinking_is_saved_as_it_was_shown",
    "thalamus-harness-module antigravity::host::tests_real::parity::words::real_antigravity_a_call_stored_before_the_runs_start_is_announced_after_it",
    "thalamus-harness-module antigravity::host::tests_real::parity::words::real_antigravity_words_of_a_run_that_never_starts_are_dropped",
    "thalamus-harness-module antigravity::host::tests_real::thrown_away_reply::real_antigravity_takes_back_a_reply_it_threw_away",
    "thalamus-harness-module antigravity::host::tests_real::made_up_turn::real_antigravity_stores_no_message_that_the_model_made_up",
    "thalamus-harness-module antigravity::host::tests_real::restored_journal::real_antigravity_a_restored_chat_sends_the_request_it_would_have_sent",
    "thalamus-harness-module antigravity::host::tests_real::restored_journal::real_antigravity_a_moved_chat_goes_on_with_the_same_request",
    "thalamus-harness-module antigravity::host::tests_real::restored_journal::real_antigravity_a_chat_of_an_older_release_moves_to_a_newer_one",
    "thalamus-harness-module antigravity::host::tests_real::restored_journal::real_antigravity_a_restored_chat_from_another_harness_keeps_its_marker_and_root",
    "thalamus-harness-module antigravity::host::tests_real::restored_journal::real_antigravity_emptied_steps_are_streamed_as_they_were_stored",
    "thalamus-harness-module antigravity::host::tests_real::restart::real_antigravity_goes_on_after_a_cut_in_a_reply",
    "thalamus-harness-module antigravity::host::tests_real::restart::real_antigravity_goes_on_after_a_cut_before_the_first_answer",
    "thalamus-harness-module antigravity::host::tests_real::restart::real_antigravity_goes_on_after_a_cut_between_two_steps",
    "thalamus-harness-module antigravity::host::tests_real::restart::real_antigravity_a_live_reader_loses_the_half_reply",
    "thalamus-harness-module antigravity::host::tests_real::restart::real_antigravity_a_cut_during_a_tool_call_ends_the_run",
    "thalamus-harness-module antigravity::host::tests_real::restart::real_antigravity_a_restart_waits_for_the_running_step",
    "thalamus-harness-module antigravity::host::tests_real::restart::real_antigravity_a_waiting_steer_joins_the_resumed_run",
    "thalamus-harness-module antigravity::host::tests_real::restart::real_antigravity_the_third_cut_of_a_step_ends_the_run",
    "thalamus-harness-module antigravity::host::tests_real::restart::real_antigravity_a_stop_ends_a_waiting_run",
    "thalamus-harness-module antigravity::host::tests_real::restart::real_antigravity_a_prompt_that_was_never_stored_is_sent_again",
    "thalamus-harness-module antigravity::host::tests_real::restart::real_antigravity_goes_on_under_a_view_with_emptied_steps",
    "thalamus-harness-module antigravity::host::tests_real::restart::real_antigravity_goes_on_around_its_own_checkpoint",
    "thalamus-harness-module antigravity::host::tests_real::restart::real_antigravity_a_resumed_run_keeps_its_step_limit",
    "thalamus-harness-module antigravity::host::tests_real::real_antigravity_records_chat_reader_pages",
    "thalamus-harness-module antigravity::host::tests_real::real_antigravity_reads_a_plan_call_with_its_attribution",
    "thalamus-harness-module antigravity::host::tests_real::call_identity::real_antigravity_serves_each_calls_identity_and_times",
    "thalamus-harness-module antigravity::host::tests_real::call_identity::real_antigravity_two_conversations_with_the_same_model_call_id",
    "thalamus-harness-module antigravity::host::tests_real::call_identity::real_antigravity_names_each_call_alike_live_and_on_display",
    "thalamus-harness-module antigravity::host::tests_real::real_antigravity_admits_plan_named_readers",
    "thalamus-harness-module antigravity::host::tests_real::real_antigravity_reports_a_suspended_login_to_the_vault",
    "thalamus-harness-module antigravity::host::tests_real::real_antigravity_ends_a_quota_limited_run",
    "thalamus-harness-module antigravity::host::tests_real::real_antigravity_keeps_the_landing_before_a_quota_refusal",
    "thalamus-harness-module antigravity::host::tests_real::real_antigravity_seals_workspace_and_indexes_hook_and_tool_results",
    "thalamus-harness-module antigravity::host::tests_real::restored_journal::real_antigravity_follows_folder_then_moves_to_another_computer",
    "thalamus-harness-module antigravity::host::tests_real::real_antigravity_tool_result_sends_only_model_facing_content",
    "thalamus-harness-module antigravity::host::tests_real::real_antigravity_program_only_data_never_reaches_the_model",
    "thalamus-harness-module antigravity::host::tests_real::real_antigravity_saves_the_cut_result_it_sends_and_keeps_it_after_a_restart",
    "thalamus-harness-module antigravity::host::tests_real::real_antigravity_delivers_a_300_second_mcp_reply",
    "thalamus-harness-module antigravity::host::tests_real::real_antigravity_offers_an_object_without_properties_as_a_no_argument_tool",
    "thalamus-harness-module antigravity::host::tests_real::real_antigravity_runs_a_tool_with_a_dot_in_its_name",
    "thalamus-harness-module antigravity::host::tests_real::real_antigravity_answer_check_aborts_the_native_retry_before_ending",
    "thalamus-harness-module antigravity::host::tests_real::real_antigravity_answer_check_prompts_the_tool_in_the_same_run",
    "thalamus-harness-module antigravity::host::tests_real::turn_receipt::real_antigravity_immediate_starts_get_a_turn_receipt",
    "thalamus-harness-module antigravity::host::tests_real::tool_lists::real_antigravity_first_prompt_of_a_new_session_waits_for_the_tool_list",
    "thalamus-harness-module antigravity::host::tests_real::tool_lists::real_antigravity_first_prompt_after_a_resume_waits_for_the_tool_list",
    "thalamus-harness-module antigravity::host::tests_real::tool_lists::real_antigravity_first_prompt_tool_list_wait_cost",
    "thalamus-harness-module antigravity::host::tests_real::tool_lists::real_antigravity_refuses_a_first_prompt_whose_tools_were_never_listed",
    "thalamus-harness-module antigravity::host::tests_real::release_change::real_antigravity_a_chat_goes_on_under_another_release_and_back",
    "thalamus-harness-module antigravity::host::tests_real::plan_changes::real_antigravity_takes_added_changed_and_removed_tools_at_the_next_run",
    # Twice the agent's own budget of tool descriptions: every tool still reaches the model.
    "thalamus-harness-module antigravity::host::tests_real::plan_changes::real_antigravity_offers_every_tool_of_a_long_list",
    "thalamus-harness-module antigravity::host::tests_real::plan_changes::real_antigravity_changes_the_model_and_effort_from_the_next_run",
    "thalamus-harness-module antigravity::host::tests_real::plan_changes::real_antigravity_renders_a_changed_system_text_from_the_next_run",
    "thalamus-harness-module antigravity::host::tests_real::plan_changes::real_antigravity_applies_a_change_made_during_a_run_only_after_it_ends",
    "thalamus-harness-module antigravity::host::tests_real::plan_changes::real_antigravity_internal_only_plan_change_keeps_the_request_bytes",
    "thalamus-harness-module antigravity::host::tests_real::plan_changes::real_antigravity_keeps_the_prompt_from_an_agent_that_never_lists_the_change",
    "thalamus-harness-module antigravity::host::tests_real::plan_changes::real_antigravity_plan_view_follows_the_agents_tool_order",
    "thalamus-harness-module antigravity::host::tests_real::plan_changes::real_antigravity_refuses_a_step_whose_system_text_lacks_the_start_text",
    "thalamus-harness-module antigravity::host::tests_real::plan_changes::waiting::real_antigravity_keeps_its_bytes_until_a_waiting_change_reaches_its_point",
    "thalamus-harness-module antigravity::host::tests_real::plan_changes::waiting::real_antigravity_applies_a_waiting_change_with_another_model",
    "thalamus-harness-module antigravity::host::tests_real::plan_changes::waiting::real_antigravity_applies_a_waiting_change_with_a_new_view",
    "thalamus-harness-module antigravity::host::tests_real::plan_changes::waiting::real_antigravity_tool_versions",
    "thalamus-harness-module antigravity::host::tests_real::plan_changes::waiting::real_antigravity_takes_a_new_version_of_a_tool_with_a_long_description",
    "thalamus-harness-module runner::tests_opencode2_real::tool_routes::real_opencode2_offers_and_runs_a_tool_without_properties",
    "thalamus-harness-module runner::tests_opencode2_real::tool_routes::real_opencode2_plan_tool_output_obeys_the_lane_limit",
    "thalamus-harness-module runner::tests_opencode2_real::tool_routes::real_opencode2_negotiated_tool_output_obeys_the_lane_limit",
    "thalamus-harness-module runner::tests_opencode2_real::tool_routes::real_opencode2_plan_tool_output_alias_obeys_the_lane_limit",
    "thalamus-harness-module runner::tests_opencode2_real::tool_routes::real_opencode2_delivered_tool_result_errors",
    "thalamus-harness-module runner::tests_opencode2_real::tool_routes::real_opencode2_program_only_data_never_reaches_the_model",
    "thalamus-harness-module runner::tests_opencode2_real::tool_routes::real_opencode2_runs_a_tool_with_a_dot_in_its_name",
    "thalamus-harness-module runner::tests_opencode2_real::tool_routes::real_opencode2_saves_the_cut_result_it_sends_and_keeps_it_after_a_restart",
    # A failed call's early live finish reports the byte size OpenCode stores for it.
    "thalamus-harness-module runner::tests_opencode2_real::tool_routes::real_opencode2_tool_finished_output_bytes_match_session_read",
    "thalamus-harness-module pi_hosted::tests::real::shared_groups::real_pi_offers_and_runs_a_tool_without_properties",
    "thalamus-harness-module pi_hosted::tests::real::shared_groups::real_pi_delivered_tool_result_errors",
    "thalamus-harness-module pi_hosted::tests::real::shared_groups::real_pi_program_only_data_never_reaches_the_model",
    "thalamus-harness-module pi_hosted::tests::real::on_demand_restart::real_pi_saves_the_cut_result_it_sends_and_keeps_it_after_a_restart",
    "thalamus-harness-module pi_hosted::tests::real::shared_groups::real_pi_plan_tool_output_obeys_the_lane_limit",
    "thalamus-harness-module antigravity::host::tests_real::real_antigravity_holds_a_second_send_interrupts_and_resumes_after_restart",
    "thalamus-harness-module antigravity::host::tests_real::real_antigravity_renders_planner_requests_from_the_compaction_view",
    "thalamus-harness-module antigravity::host::tests_real::real_antigravity_view_during_setup_is_in_the_first_request",
    "thalamus-harness-module antigravity::host::tests_real::real_antigravity_resume_reseals_the_rewritten_newest_step",
    "thalamus-harness-module antigravity::host::tests_real::real_antigravity_structured_submit_ends_at_the_tool_step",
    "thalamus-harness-module antigravity::host::tests_real::real_antigravity_structured_submit_reports_schema_failure",
    "thalamus-harness-module antigravity::host::tests_real::real_antigravity_offers_submit_result_to_the_runs_that_ask_for_it",
    "thalamus-harness-module antigravity::host::tests_real::real_antigravity_structured_final_text_uses_the_stored_reply",
    "thalamus-harness-module antigravity::host::tests_real::real_antigravity_keeps_history_while_a_tool_turn_streams",
    "thalamus-harness-module antigravity::host::tests_real::ordered_feed::real_antigravity_ordered_feed_keeps_the_models_order",
    "thalamus-harness-module antigravity::host::tests_real::ordered_feed::real_antigravity_ordered_feed_takes_a_reader_in_the_middle_of_a_reply",
    "thalamus-harness-module antigravity::host::tests_real::ordered_feed::real_antigravity_ordered_feed_drops_a_reply_the_agent_threw_away",
    "thalamus-harness-module antigravity::host::tests_real::parity::quiet_call::real_antigravity_a_long_call_costs_few_reads_and_its_answer_shows_at_once",
    "thalamus-harness-module antigravity::host::tests_real::pictures::alone::real_antigravity_takes_a_photo_without_words",
    "thalamus-harness-module antigravity::host::tests_real::plain_feed::real_antigravity_keeps_the_plain_feed_for_a_reader_that_asks_for_no_order",
    "thalamus-harness-module runner::import::tests_real::opencode2::real_opencode2_imports_stock_parts_and_applies_views",
    "thalamus-harness-module runner::import::tests_real::opencode2::real_opencode2_imports_inline_parts_unchanged",
    "thalamus-harness-module runner::import::tests_real::opencode2::real_opencode2_260_import_replays_signed_thinking_and_names_blob_refusal",
    "thalamus-harness-module runner::import::tests_real::opencode2::real_opencode2_reimports_a_deleted_chat_under_a_new_session_id",
    "thalamus-harness-module runner::import::tests_real::opencode2::both_programs::real_opencode2_imports_chats_that_went_on_in_open_code_1",
    "thalamus-harness-module runner::import::tests_real::opencode2::converted::real_opencode2_imports_converted_open_code_1",
    "thalamus-harness-module runner::import::tests_real::opencode2::from_opencode1::real_opencode2_imports_open_code_1_directly",
    "thalamus-harness-module runner::import::tests_real::opencode2::from_opencode1::real_opencode2_imports_a_long_open_code_1_chat",
    "thalamus-harness-module runner::import::tests_real::opencode2::interrupted::real_opencode2_imports_interrupted_assistants_without_losing_ordinals",
    "thalamus-harness-module runner::import::tests_real::opencode2::marked::real_opencode2_import_keeps_the_prompts_that_a_plugin_marked",
    "thalamus-harness-module runner::import::tests_real::opencode2::new_place::real_opencode2_starts_an_imported_chat_in_another_folder",
    "thalamus-harness-module runner::import::tests_real::pi::real_pi_imports_the_active_path_and_applies_views",
    "thalamus-harness-module runner::import::tests_real::pi::real_pi_starts_an_imported_chat_in_another_folder",
    # npm's own install of Pi, and a set of its sign-ins from probes/pi-sign-ins/set.mjs.
    "thalamus-harness-module runner::import::tests_real::persons_pi::real_pi_that_a_person_installed_runs_without_a_deployment_file",
    "thalamus-harness-module runner::tests_opencode2_real::serves::real_opencode2_serves_uses_the_catalog_and_excludes_an_unsupported_driver",
    # claustrum-auth's google-platform provider (a stand-in unless a real package is named):
    # served under google, and a google run selects it.
    "thalamus-harness-module runner::tests_opencode2_real::google_platform::real_opencode2_runs_google_models_on_claustrums_google_platform_provider",
    "thalamus-harness-module runner::tests_claude_code_real::whole_reply::real_claude_code_thinking_updates_indexes_the_whole_reply_once",
    # The host looks for its program: refused, installed from a loopback archive of the real
    # program, then replaced by the person's own copy and removed.
    "thalamus-harness-module runner::tests_claude_code_real::installed::real_claude_code_chat_goes_on_once_it_is_installed_updated_and_removed",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_no_surface_refresh_changes_no_request_bytes",
    "thalamus-harness-module pi_head::open::tests::real_pi_no_surface_refresh_changes_no_request_bytes",
    "thalamus-harness-module pi_head::open::tests::release_compat::real_pi_reopens_each_release_journal_without_changing_request_bytes",
    "thalamus-harness-module pi_head::open::tests::routing_bridge_proof_reaches_the_pi_continuation",
    "thalamus-harness-module opencode2::endpoint::tests::routing_bridge_proof_reaches_the_opencode_continuation",
    "thalamus-harness-module runner::tests_opencode2_real::senders_refresh::real_opencode2_senders_refresh_keeps_request_bytes",
    "thalamus-harness-module runner::tests_opencode2_real::senders_refresh::real_opencode2_senders_refresh_notes_only",
    "thalamus-harness-module runner::tests_opencode2_real::senders_refresh::real_opencode2_senders_refresh_immediate_catalog_change",
    "thalamus-harness-module runner::tests_opencode2_real::senders_refresh::real_opencode2_senders_refresh_pending_catalog_change",
    "thalamus-harness-module pi_head::open::tests::senders_refresh::real_pi_senders_refresh_keeps_request_bytes",
    "thalamus-harness-module pi_head::open::tests::senders_refresh::real_pi_senders_refresh_notes_only",
    "thalamus-harness-module pi_head::open::tests::senders_refresh::real_pi_senders_refresh_immediate_catalog_change",
    "thalamus-harness-module pi_head::open::tests::senders_refresh::real_pi_senders_refresh_pending_catalog_change",
    "thalamus-harness-module runner::tests_claude_code_real::senders_refresh::real_claude_code_senders_refresh_keeps_request_bytes",
    "thalamus-harness-module runner::tests_claude_code_real::senders_refresh::real_claude_code_senders_refresh_notes_only",
    "thalamus-harness-module runner::tests_claude_code_real::senders_refresh::real_claude_code_senders_refresh_immediate_catalog_change",
    "thalamus-harness-module runner::tests_claude_code_real::senders_refresh::real_claude_code_senders_refresh_pending_catalog_change",
    "thalamus-harness-module pi_head::open::tests::intake::real_pi_an_aborted_tool_batch_keeps_every_error_result",
    "thalamus-harness-module runner::tests_claude_code_real::attest::real_claude_code_attest_resolves_view_tags_and_keeps_send_marks",
    "thalamus-harness-module runner::tests_claude_code_real::output_refs::real_claude_code_shows_the_output_that_a_reply_names",
    "thalamus-harness-module runner::tests_claude_code_real::pre_tool::real_claude_code_a_denied_and_a_rewritten_tool_call",
    "thalamus-harness-module runner::tests_claude_code_real::message_hooks::real_claude_code_a_word_that_a_module_took_out_is_nowhere",
    "thalamus-harness-module runner::tests_claude_code_real::message_hooks::real_claude_code_a_hook_taken_away_during_a_run_is_not_asked_after_a_restart",
    "thalamus-harness-module runner::tests_claude_code_real::post_tool::real_claude_code_a_secret_across_the_cut_is_hidden",
    "thalamus-harness-module runner::tests_claude_code_real::post_tool::real_claude_code_the_note_names_the_file_with_the_whole_text",
    "thalamus-harness-module runner::tests_opencode2_real::pre_tool::real_opencode2_a_denied_and_a_rewritten_tool_call",
    "thalamus-harness-module runner::tests_opencode2_real::message_hooks::real_opencode2_a_word_that_a_module_took_out_is_nowhere",
    "thalamus-harness-module runner::tests_opencode2_real::message_hooks::real_opencode2_a_hook_taken_away_during_a_run_is_not_asked_after_a_restart",
    "thalamus-harness-module runner::tests_opencode2_real::post_tool::real_opencode2_a_secret_across_the_cut_is_hidden",
    "thalamus-harness-module runner::tests_opencode2_real::post_tool::real_opencode2_the_note_names_the_file_with_the_whole_text",
    # A real server killed during streamed output leaves a partial reply for live intake.
    "thalamus-harness-module runner::tests_opencode2_real::abandoned_reply::unwoken::real_opencode2_resumes_a_cut_turn_whose_prompt_waits_unwoken",
    "thalamus-harness-module runner::tests_opencode2_real::abandoned_reply::unwoken::real_opencode2_a_stop_takes_back_a_resume_prompt_that_waits",
    "thalamus-harness-module runner::tests_opencode2_real::abandoned_reply::real_opencode2_takes_a_killed_servers_abandoned_reply_before_the_next_prompt",
    "thalamus-harness-module runner::tests_opencode2_real::abandoned_reply::real_opencode2_resumes_a_cut_step_under_the_same_run",
    "thalamus-harness-module pi_hosted::tests::real::real_pi_resumes_a_cut_step_under_the_same_run",
    # A real server killed while a reply's call runs; the next server interrupts the call.
    "thalamus-harness-module runner::tests_opencode2_real::abandoned_reply::real_opencode2_takes_in_again_a_cut_reply_whose_call_the_next_turn_interrupted",
    "thalamus-harness-module runner::tests_opencode2_real::abandoned_reply::real_opencode2_a_start_repairs_a_cut_reply_pinned_to_its_earlier_body",
    # Exact first-request HTTP 400 length refusals, then normal replies, with a compaction provider.
    "thalamus-harness-module runner::tests_opencode2_real::length_refusal::real_opencode2_length_refusal_anthropic",
    "thalamus-harness-module runner::tests_opencode2_real::length_refusal::real_opencode2_length_refusal_openai",
    "thalamus-harness-module runner::tests_opencode2_real::length_refusal::real_opencode2_length_refusal_control",
    "thalamus-harness-module pi_head::open::tests::length_refusal::real_pi_length_refusal_anthropic",
    "thalamus-harness-module pi_head::open::tests::length_refusal::real_pi_length_refusal_openai",
    "thalamus-harness-module pi_head::open::tests::length_refusal::real_pi_length_refusal_control",
    "thalamus-harness-module runner::tests_claude_code_real::length_refusal::real_claude_code_length_refusal_anthropic",
    "thalamus-harness-module runner::tests_claude_code_real::length_refusal::real_claude_code_length_refusal_control",
    "thalamus-harness-module runner::tests_opencode2_real::length_refusal::real_opencode2_length_refusal_rides_and_the_next_send_renders_its_view_anthropic",
    "thalamus-harness-module runner::tests_opencode2_real::length_refusal::real_opencode2_length_refusal_rides_and_the_next_send_renders_its_view_openai",
    "thalamus-harness-module pi_head::open::tests::length_refusal::real_pi_length_refusal_rides_and_the_next_send_renders_its_view_anthropic",
    "thalamus-harness-module pi_head::open::tests::length_refusal::real_pi_length_refusal_rides_and_the_next_send_renders_its_view_openai",
    "thalamus-harness-module runner::tests_claude_code_real::length_refusal::real_claude_code_length_refusal_rides_and_the_next_send_renders_its_view",
    # "Send now" (`session.promote`) on real OpenCode 2: a queued message joins the
    # running turn after the tool's result, never inside it.
    "thalamus-harness-module runner::tests_opencode2_real::promote::real_opencode2_promoted_send_joins_the_turn_after_its_tools_result",
    # A real OpenCode server exits while its holder stays available: two typed
    # connection refusals must return the send without a later prompt replay.
    "thalamus-harness-module runner::tests_opencode2_real::not_delivered::real_opencode2_unreachable_server_retries_once_then_never_receives_the_prompt",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_fork_extends_the_heads_last_request_on_the_responses_route",
    "thalamus-harness-module runner::tests_opencode2_real::sealed_launch::real_opencode2_does_not_discover_claude_instruction_files",
    "thalamus-harness-module runner::tests_opencode2_real::sealed_launch::real_opencode2_does_not_load_a_plugin_from_the_private_project",
    "thalamus-harness-module runner::tests_opencode2_real::sealed_launch::real_opencode2_plugin_environment_cannot_enable_automations",
    "thalamus-harness-module runner::tests_opencode2_real::sealed_launch::real_opencode2_260_preserves_the_catalog_claude_window_and_output_limit",
    # A prompt or steer parked in a real OpenCode 2 server's inbox when the server stops
    # is withdrawn through the next server and runs once, in order; a module dying in
    # between leaves the old runs to the next instance; a kept server drains its inbox.
    "thalamus-harness-module runner::tests_opencode2_real::parked_at_stop::real_opencode2_lands_a_prompt_listed_behind_an_indexed_row",
    "thalamus-harness-module runner::tests_opencode2_real::parked_at_stop::real_opencode2_replaces_a_server_while_an_idle_head_is_frozen",
    "thalamus-harness-module runner::tests_opencode2_real::parked_at_stop::real_opencode2_a_prompt_parked_at_a_server_stop_runs_once_in_order",
    "thalamus-harness-module runner::tests_opencode2_real::parked_at_stop::real_opencode2_the_watcher_retries_an_ending_on_the_attached_replacement",
    "thalamus-harness-module runner::tests_opencode2_real::parked_at_stop::real_opencode2_an_instance_dying_before_the_old_runs_end_leaves_them_to_the_next",
    "thalamus-harness-module runner::tests_opencode2_real::parked_at_stop::real_opencode2_a_steer_parked_at_a_server_stop_joins_the_resumed_run",
    "thalamus-harness-module runner::tests_opencode2_real::parked_at_stop::real_opencode2_a_restart_keeping_the_server_leaves_a_parked_steer_to_it",
    "thalamus-harness-module runner::tests_opencode2_real::promote::real_opencode2_legacy_queue_promoted_send_joins_the_turn",
    "thalamus-harness-module runner::tests_opencode2_real::host_unavailable::real_opencode2_host_unavailable_retires_before_a_delayed_admission_and_never_posts",
    # A move script's marker must bound the first real OpenCode turn without replacing
    # the provider's moved view or changing its cached request prefix.
    "thalamus-harness-module runner::tests_opencode2_real::moved_script_marker::real_opencode2_a_moved_head_with_a_script_marker",
    # A marker OpenCode holds but the kept window missed must still answer its rows.
    "thalamus-harness-module runner::tests_opencode2_real::marker_after_cut_reply::real_opencode2_a_marker_after_a_killed_servers_reply_answers_its_rows",
    "thalamus-harness-module runner::tests_opencode2_real::marker_interrupted::real_opencode2_an_interrupted_marker_is_replaced_under_a_new_id",
    "thalamus-harness-module runner::tests_opencode2_real::marker_unseen::real_opencode2_a_marker_the_kept_window_missed_still_answers_its_rows",
    # Private pinned hosts expose the effective bootstrap config/runtime; no operator state or quota.
    "thalamus-harness-module pi_head::open::tests::real_pi_head_attaches_runs_plan_tools_and_takes_a_delivery",
    "thalamus-harness-module pi_head::open::tests::attachments::real_pi_uploads_a_photo_to_the_model_and_reads_it_back",
    # PI_BIN (the pinned Pi) and python3 (loopback model): records a reply to the app message that sent a photo.
    "thalamus-harness-module pi_head::open::tests::attest_photo::real_pi_tag_read_answers_an_app_photo_message",
    # PI_BIN (the pinned Pi) and python3 (loopback model): a fork of a real Pi head goes out as
    # the head's request as of its preparation, a tool call ends it, a restarted Pi has no
    # base for it, and a routing hold refuses it before any request.
    "thalamus-harness-module pi_head::open::tests::forks::real_pi_fork_extends_the_heads_request_as_of_its_preparation",
    "thalamus-harness-module pi_head::open::tests::forks::fork_effort::real_pi_fork_effort_hint_reaches_the_extension",
    "thalamus-harness-module pi_head::open::tests::forks::real_pi_fork_tool_call_ends_the_fork",
    "thalamus-harness-module pi_head::open::tests::forks::real_pi_fork_held_account_refuses_the_question",
    "thalamus-harness-module pi_head::open::tests::forks::tools_tests::real_pi_fork_tools_siblings_keep_the_head_bytes_and_bill_each_request",
    "thalamus-harness-module pi_head::open::tests::forks::tools_tests::real_pi_fork_tools_eighth_reply_stops_without_an_unanswered_call_in_the_branch",
    "thalamus-harness-module pi_head::open::tests::forks::tools_tests::real_pi_fork_tools_timeout_withdraws_and_bills_the_completed_step_once",
    "thalamus-harness-module runner::tests_claude_code_real::forks::real_claude_code_fork_extends_the_heads_request_as_of_its_preparation",
    "thalamus-harness-module runner::tests_claude_code_real::forks::real_claude_code_fork_on_a_tool_call_leaves_the_answer_out",
    "thalamus-harness-module runner::tests_claude_code_real::forks::real_claude_code_fork_held_account_refuses_the_ask",
    "thalamus-harness-module runner::tests_claude_code_real::forks::real_claude_code_fork_after_a_module_restart_has_no_base",
    "thalamus-harness-module runner::tests_claude_code_real::forks::real_claude_code_fork_end_keeps_the_ask_waiting_on_its_model",
    "thalamus-harness-module runner::tests_claude_code_real::forks::real_claude_code_fork_uses_its_prepared_base_after_module_restart",
    "thalamus-harness-module runner::tests_claude_code_real::forks::tools_tests::real_claude_code_fork_tools_keeps_native_blocks_and_bills_each_request",
    "thalamus-harness-module runner::tests_claude_code_real::forks::tools_tests::real_claude_code_fork_tools_places_eighth_instruction_with_results",
    "thalamus-harness-module runner::tests_claude_code_real::forks::tools_tests::real_claude_code_fork_tools_timeout_withdraws_and_keeps_billing",
    "thalamus-harness-module runner::tests_claude_code_real::forks::tools_tests::real_claude_code_fork_tools_refuses_calls_when_base_has_no_generation",
    # PI_BIN (the pinned Pi) and python3 (loopback model): a real Pi head takes
    # ordered and template sends and interrupts from a sender authorized by the plan,
    # applies a plan change at its next run, and invokes the pre_user hook before
    # sending typed or module-sent prompts to the model.
    "thalamus-harness-module pi_head::open::tests::a_plan_named_sender_delivers_ordered_and_template_sends",
    "thalamus-harness-module pi_head::open::tests::a_plan_named_sender_stops_a_running_pi_turn",
    # The same on a Pi head: each module-sent message names its send's own key.
    "thalamus-harness-module pi_head::open::tests::real_pi_module_messages_name_their_send_ids",
    # The same Pi: a plan tool call's tag read answers the person's message its request
    # showed under that number, with the app's client_message_id.
    "thalamus-harness-module pi_head::open::tests::real_pi_tag_read_answers_a_person_message",
    "thalamus-harness-module pi_head::open::tests::output_refs::real_pi_shows_the_output_that_a_reply_names",
    "thalamus-harness-module pi_head::open::tests::real_pi_head_applies_a_plan_change_at_the_next_run",
    # PI_BIN, Node and python3: the hosted Pi reader's order against two model requests,
    # before and after a change that adds a tool.
    "thalamus-harness-module pi_hosted::tests::real::plan_view::real_hosted_pi_plan_view_follows_request_tool_order",
    "thalamus-harness-module pi_head::open::tests::real_pi_head_a_tool_change_strips_earlier_signed_reasoning",
    # The same Pi: a deferred plan change keeps the old surface on the same model and
    # applies at the run after the person switches Pi to another model.
    "thalamus-harness-module pi_head::open::tests::real_pi_head_applies_a_deferred_plan_change_when_the_model_changes",
    "thalamus-harness-module pi_head::open::tests::real_pi_head_passes_sent_prompts_through_pre_user_once",
    "thalamus-harness-module pi_head::open::tests::real_pi_head_renders_its_compaction_view_and_writes_a_marker",
    # The same Pi: the prompt-size reading a notice carries names the view its request was
    # rendered with, and still names the older view while a request rendered under a
    # newer one is held in flight (`Conditions.last_prompt_view`).
    "thalamus-harness-module pi_head::open::tests::real_pi_head_a_reading_names_the_view_its_request_rendered_with",
    # The same Pi, recorded (every request rendered in full and asked) and not: every
    # request is the same bytes, only the first asks on the second, each later one goes out
    # joined, and the compaction provider still hears of every entry.
    "thalamus-harness-module pi_head::open::tests::real_pi_head_a_request_that_doesnt_ask_is_the_full_render",
    # The same Pi: a head adopted without a compaction provider gains one by a plan
    # change; the next run's first request asks the module again, Setup reaches the new
    # provider for the history already there, and the provider's view renders after.
    "thalamus-harness-module pi_head::open::tests::real_pi_head_refresh_adds_a_compaction_provider",
    # The same Pi: a step whose thinking is billed only inside its output tokens reads on
    # the provider's page with a reasoning estimate (the output less its counted reply),
    # and the page and every notice carrying token counts name the tokenizer that counted
    # them (`token_family`).
    "thalamus-harness-module pi_head::open::tests::real_pi_head_pages_carry_a_steps_reasoning_estimate",
    "thalamus-harness-module pi_head::open::tests::real_pi_head_a_large_inventory_does_not_stop_a_non_default_models_step",
    "thalamus-harness-module pi_head::open::tests::real_pi_head_sends_a_reminder_with_the_next_tool_result",
    "thalamus-harness-module pi_head::open::tests::real_pi_head_a_rides_receipt_names_the_message_that_holds_the_result",
    # The same Pi: a turn of two model steps queues one step hint per step, with the
    # token counts Pi stored, ahead of the turn's end.
    "thalamus-harness-module pi_head::open::tests::real_pi_head_a_two_step_turn_publishes_a_step_hint_per_step",
    # The same Pi: a head held and idle is exported for its move to Broca, as a copy of
    # its journal to the last complete line beside a side file of its sends; a waiting
    # send or a running turn refuses the export with nothing written.
    "thalamus-harness-module pi_head::open::tests::export::real_pi_head_exports_for_broca",
    # The same Pi: each tool call is served with its key and the times Pi stored its reply
    # and its result, and a ride is a notice on the result entry that carried it.
    "thalamus-harness-module pi_head::open::tests::real_pi_head_serves_call_keys_times_and_ride_notices",
    # Real Pi: background-command notices replace only waiting reminders, expire
    # before delivery, and leave delivered reminders intact; unkeyed sends are a control.
    "thalamus-harness-module pi_head::open::tests::aft_notices::real_pi_head_aft_notice_replaces_waiting_reminders",
    "thalamus-harness-module pi_head::open::tests::aft_notices::real_pi_head_aft_notice_without_key_delivers_waiting_reminders",
    "thalamus-harness-module pi_head::open::tests::aft_notices::real_pi_head_aft_notice_expired_reminder_never_delivered",
    "thalamus-harness-module pi_head::open::tests::aft_notices::real_pi_head_aft_notice_delivered_reminder_is_not_replaced",
    "thalamus-harness-module pi_head::open::tests::real_pi_head_lists_a_runs_tool_calls",
    "thalamus-harness-module pi_head::open::tests::tool_versions::real_pi_head_tool_versions",
    # The same Pi: a live attach while a call runs first replays the running step's
    # controls (the reply's start and the call's start) before the display snapshot, and
    # a live attach with the run over replays nothing.
    "thalamus-harness-module pi_head::open::tests::real_pi_head_live_attach_mid_call_replays_the_steps_controls",
    # The same Pi, beside a stand-in for the Anthropic auth plugin: a template reminder
    # listing turn_system first rides its tool result while the model takes no turn notes,
    # then lands as a note listed with the same anchor and text on every later request.
    "thalamus-harness-module pi_head::open::tests::real_pi_head_turn_notes_reach_the_auth_plugin_on_every_later_request",
    "thalamus-harness-module pi_head::open::tests::real_pi_head_a_waiting_plan_change_reaches_the_model_as_a_plan_note",
    "thalamus-harness-module pi_head::open::tests::real_pi_head_billing_report_matches_its_row_by_response_id",
    "thalamus-harness-module pi_head::open::tests::payer_refusal_fallback::real_pi_records_payer_refusal_fallback",
    "thalamus-harness-module pi_head::open::tests::payer_refusal_fallback::real_pi_records_payer_refusal_fallback_2_18_0",
    # The same Pi: a plan tool call Pi would run on a coerced copy of its arguments (a
    # null for a required string) never reaches the provider and the model reads why; a
    # valid call reaches it exactly as the model wrote it.
    "thalamus-harness-module pi_head::open::tests::real_pi_head_runs_plan_tools_only_on_the_arguments_the_model_wrote",
    # The same Pi, after `tests/pi_move/run.sh` ran the base build's first half into
    # PI_MOVE_IN: `move-sessions` copies a head from `thalamus-pi` into this module, the
    # head reattaches, its reads, compaction view and checkpoint are unchanged, the call
    # before the move keeps its key and names `thalamus-pi` as its carrier, and a call
    # after it has this module's key.
    "thalamus-harness-module pi_head::open::tests::moved::real_pi_head_moved_from_thalamus_pi_keeps_its_history_view_and_calls",
    # PI_BIN (the pinned Pi), Node on PATH, python3 (loopback model) and a clean
    # build (the extension folder is named by its commit): the module starts a listed head's
    # Pi headless, the head attaches and completes a runner send, a killed Pi is started and
    # attached again, and `pi-head remove` stops it with no Pi left.
    "thalamus-harness-module pi_hosted::tests::real::real_hosted_pi_head_runs_restarts_and_stops",
    "thalamus-harness-module pi_hosted::tests::real::seal::real_hosted_pi_seals_project_resources_and_uses_no_default_system_text",
    "thalamus-harness-module pi_hosted::tests::real::send_answers_early::real_hosted_pi_first_send_answers_pending_then_runs_the_turn",
    "thalamus-harness-module pi_hosted::tests::real::send_answers_early::real_hosted_pi_hold_wins_a_delayed_handover_then_wakes_one_turn",
    "thalamus-harness-module pi_hosted::tests::real::delivery_groups::real_pi_retract_withdraws_only_the_pending_submission",
    "thalamus-harness-module pi_hosted::tests::real::delivery_groups::real_pi_user_command_replies_are_private_to_the_owner_relay",
    "thalamus-harness-module pi_hosted::tests::real::delivery_groups::real_pi_stream_resumes_strictly_after_a_read_head",
    "thalamus-harness-module pi_hosted::tests::real::delivery_groups::real_pi_retention_expires_a_worker_and_does_not_expire_a_listed_head",
    "thalamus-harness-module pi_hosted::tests::real::delivery_groups::real_pi_interrupt_takes_back_a_running_batch_and_starts_its_own_turn",
    "thalamus-harness-module pi_hosted::tests::real::delivery_groups::real_pi_stop_takes_back_a_running_batch",
    "thalamus-harness-module pi_hosted::tests::real::delivery_groups::real_pi_interrupt_reconciles_a_waiting_steer",
    "thalamus-harness-module pi_hosted::tests::real::delivery_groups::real_pi_shows_a_joining_message_in_one_place_live_and_stored",
    "thalamus-harness-module pi_hosted::tests::real::real_hosted_pi_with_closed_stdin_retries_once_then_reads_not_delivered",
    # The same setup, with the module controlling the hosted Pi over Pi's RPC mode: a turn's
    # busy and idle come from Pi's own events, Stop ends the turn cancelled and preserves
    # an untaken steer for its own run, a module restart mid-turn reads the new Pi's state
    # with get_state, a send's own model is switched to before its prompt, and a Pi whose
    # attach is refused is stopped within seconds.
    "thalamus-harness-module pi_hosted::tests::real::real_hosted_pi_heads_busy_and_idle_come_from_rpc",
    "thalamus-harness-module pi_hosted::tests::real::real_hosted_pi_head_stop_cancels_the_turn_and_runs_an_untaken_steer",
    # "Send now" (`session.promote`) on a real Pi head: a queued message reaches Pi as its
    # RPC steer and joins the turn after the tool's result, never inside it.
    "thalamus-harness-module pi_hosted::tests::real::real_hosted_pi_head_promoted_send_joins_the_turn_after_its_tools_result",
    "thalamus-harness-module pi_hosted::tests::real::real_hosted_pi_head_legacy_queue_promoted_send_joins_the_turn",
    "thalamus-harness-module pi_hosted::tests::real::real_hosted_pi_head_resumes_a_stored_promotion_as_the_next_turn",
    "thalamus-harness-module pi_hosted::tests::real::real_hosted_pi_head_restarted_mid_turn_reads_pis_state_back",
    # The same on Pi: a turn in flight finishes under its run id after a start that opens
    # the store again and adopts the held Pi; Pi killed ends a run host_exited, its holder
    # killed ends one holder_lost.
    "thalamus-harness-module pi_hosted::tests::real::real_hosted_pi_head_turn_survives_a_restart_and_runs_end_by_holder_evidence",
    "thalamus-harness-module pi_hosted::tests::real::restart_execute::real_hosted_pi_a_cut_execute_does_not_run_before_the_resumed_step",
    "thalamus-harness-module pi_hosted::tests::real::on_demand_restart::real_pi_session_turn_survives_module_restart",
    "thalamus-harness-module pi_hosted::tests::real::on_demand_restart::real_pi_plan_pause_resumes_the_request_after_a_tool",
    # After a turn that called a plan tool, the old instance lets its store go at once.
    "thalamus-harness-module pi_hosted::tests::real::on_demand_restart::real_pi_session_tool_turn_survives_module_restart",
    "thalamus-harness-module pi_hosted::tests::real::on_demand_restart::real_pi_session_survives_a_module_restart_during_a_tool_call",
    "thalamus-harness-module pi_hosted::tests::real::on_demand_restart::real_pi_session_roots_and_payer_rows_survive_reattach",
    "thalamus-harness-module pi_hosted::tests::real::on_demand::real_pi_send_started_call_joins_its_journal_dispatch",
    "thalamus-harness-module pi_hosted::tests::real::on_demand::real_pi_runs_a_tool_with_a_dot_in_its_name",
    "thalamus-harness-module pi_hosted::tests::real::on_demand::real_pi_session_starts_from_a_worker_plan",
    "thalamus-harness-module pi_hosted::tests::real::on_demand::real_pi_session_tool_free_turns_survive_idle_stop",
    "thalamus-harness-module pi_hosted::tests::real::on_demand::real_pi_no_tools_chat_offers_none_after_a_plan_refresh_and_a_restart",
    "thalamus-harness-module pi_hosted::tests::real::media_only::real_pi_takes_a_photo_without_words_idle_and_as_a_steer",
    "thalamus-harness-module pi_hosted::tests::real::release::real_pi_released_chat_leaves_nothing_whether_idle_or_running",
    "thalamus-harness-module pi_hosted::tests::real::release::real_pi_released_listed_head_stays_stopped_until_it_is_adopted_again",
    "thalamus-harness-module pi_hosted::tests::real::on_demand::real_pi_fork_changing_effort_finishes_before_the_head_is_parked",
    "thalamus-harness-module pi_hosted::tests::real::on_demand::real_pi_fork_keeps_its_base_bytes_after_idle_stop",
    "thalamus-harness-module pi_head::open::tests::forks::real_pi_fork_after_a_pi_restart_is_asked_after_the_stored_messages",
    "thalamus-harness-module pi_hosted::tests::real::on_demand::real_pi_structured_final_text_is_validated",
    "thalamus-harness-module pi_hosted::tests::real::on_demand::real_pi_structured_invalid_submit_does_not_end_the_turn",
    "thalamus-harness-module pi_hosted::tests::real::on_demand::real_pi_structured_submit_orders_siblings_and_ends_one_turn",
    "thalamus-harness-module pi_hosted::tests::real::on_demand::real_pi_provider_step_pair",
    "thalamus-harness-module pi_hosted::tests::real::shared_groups::real_pi_shared_groups_head_sender_reports_each_callers_own_grant",
    "thalamus-harness-module pi_hosted::tests::real::shared_groups::real_pi_shared_groups_rich_ui_stamps_only_the_writing_runs_assistant_rows",
    "thalamus-harness-module pi_hosted::tests::real::shared_groups::real_pi_shared_groups_run_usage_counts_a_tool_turn_once",
    "thalamus-harness-module pi_hosted::tests::real::shared_groups::real_pi_tool_routes_reach_the_model",
    "thalamus-harness-module pi_hosted::tests::real::pre_tool::real_pi_a_denied_and_a_rewritten_tool_call",
    "thalamus-harness-module pi_hosted::tests::real::message_hooks::real_pi_a_word_that_a_module_took_out_is_nowhere",
    "thalamus-harness-module pi_hosted::tests::real::message_hooks::real_pi_a_hook_taken_away_during_a_run_is_not_asked_after_a_restart",
    "thalamus-harness-module pi_hosted::tests::real::model_change::real_pi_goes_on_with_the_earlier_model_when_the_picked_one_refuses",
    "thalamus-harness-module pi_hosted::tests::real::model_change::real_pi_takes_a_picked_model_at_its_next_request",
    "thalamus-harness-module pi_hosted::tests::real::model_change::real_pi_takes_another_thinking_level_at_its_next_request",
    "thalamus-harness-module pi_hosted::tests::real::post_tool::real_pi_a_secret_across_the_cut_is_hidden",
    "thalamus-harness-module pi_hosted::tests::real::post_tool::real_pi_the_note_names_the_file_with_the_whole_text",
    "thalamus-harness-module pi_hosted::tests::real::shared_groups::real_pi_shared_groups_session_usage_does_not_decrease_on_undo",
    "thalamus-harness-module pi_hosted::tests::real::shared_groups::real_pi_shared_groups_system_text_default_requires_the_provider_declaration",
    "thalamus-harness-module pi_hosted::tests::real::shared_groups::real_pi_shared_groups_turn_directives_reads_wake_from_completed_text",
    "thalamus-harness-module pi_hosted::tests::real::on_demand::run_limits::real_pi_run_limits_stop_before_dispatch",
    "thalamus-harness-module pi_hosted::tests::real::on_demand::run_limits::real_pi_run_limits_cap_every_anthropic_request",
    "thalamus-harness-module pi_hosted::tests::real::on_demand::run_limits::real_pi_tool_repetition_guidance_reaches_the_model",
    "thalamus-harness-module pi_hosted::tests::real::on_demand::run_limits::real_pi_run_limits_end_a_cut_answer_without_continuing",
    "thalamus-harness-module pi_hosted::tests::real::on_demand::run_limits::real_pi_cut_call_continues_and_three_cut_steps_end_run",
    "thalamus-harness-module pi_hosted::tests::real::on_demand::run_limits::real_pi_run_limits_allow_a_final_submit_and_skip_both_siblings",
    # Two real hosted heads restart independently after a change to their auth package.
    "thalamus-harness-module pi_hosted::tests::real::host_update_drain::real_hosted_pi_launch_update_replaces_idle_and_busy_heads_independently",
    "thalamus-harness-module pi_hosted::tests::real::host_update_drain::real_hosted_pi_adopts_carried_head_with_older_model_facts",
    "thalamus-harness-module pi_hosted::tests::real::host_update_drain::real_hosted_pi_stays_stopped_while_its_model_catalog_is_withdrawn",
    "thalamus-harness-module pi_hosted::tests::real::real_hosted_pi_head_switches_to_a_sends_model_before_its_prompt",
    "thalamus-harness-module pi_hosted::tests::real::real_hosted_pi_head_refused_at_attach_and_sent_nothing_is_started_again",
    "thalamus-harness-module pi_hosted::tests::real::real_hosted_pi_head_applies_a_report_queued_while_the_module_was_away_once",
    "thalamus-harness-module pi_hosted::tests::real::real_hosted_pi_heads_vault_accessor_reads_and_watches_across_a_module_restart",
    # The same setup: a tool call held by its provider when the module stops is answered
    # from its durable record after the module comes back, and reaches the provider once.
    "thalamus-harness-module pi_hosted::tests::real::real_hosted_pi_head_held_tool_call_survives_a_module_restart",
    "thalamus-harness-module pi_hosted::tests::real::real_hosted_pi_head_recovers_an_unanswered_tool_after_restart",
    # The same setup: with the module away mid-run, the head holds the run's next model
    # request until a module instance has adopted it again; an unattached managed head
    # runs no agent, whether its attach is still unanswered or was refused.
    "thalamus-harness-module pi_hosted::tests::real::real_hosted_pi_head_waits_for_its_module_before_its_next_model_request",
    "thalamus-harness-module pi_hosted::tests::real::real_hosted_pi_head_unattached_runs_no_agent",
    "thalamus-harness-module pi_hosted::tests::real::host_unavailable::real_hosted_pi_host_unavailable_retires_before_reattach_and_never_hands_over",
    "thalamus-harness-module pi_hosted::tests::real::real_hosted_pi_head_refused_at_attach_runs_no_agent_and_is_started_again",
    "thalamus-harness-module pi_hosted::tests::real::real_hosted_pi_head_attaches_after_an_outage_at_its_start_and_offers_the_plans_tools",
    # The same setup: a steer Pi kept queued through an abort the module didn't make is
    # cleared once Pi settles and the next send completes; the live stream carries on
    # after a template send; after a restart a run with no thinking variant runs at Pi's
    # default level; a variant the model can't run is refused before the model is called.
    "thalamus-harness-module pi_hosted::tests::real::real_hosted_pi_head_clears_a_steer_an_abort_left_in_pis_queue",
    "thalamus-harness-module pi_hosted::tests::real::real_hosted_pi_head_streams_live_after_a_template_send",
    # Real Pi and its loopback model: record tool input while it streams and on mid-call attach.
    "thalamus-harness-module pi_hosted::tests::real::tool_input_delta::real_pi_records_tool_input_delta",
    "thalamus-harness-module pi_hosted::tests::real::stopped_usage::real_pi_stopped_usage_keeps_anthropic_message_start_counts",
    "thalamus-harness-module pi_hosted::tests::real::stopped_reply::real_pi_answer_check_steer_follows_the_reply_that_did_not_see_it",
    "thalamus-harness-module pi_hosted::tests::real::say_live::real_pi_say_live_and_read",
    "thalamus-harness-module pi_hosted::tests::real::say_live::real_pi_answer_check_aborts_the_native_retry_before_ending",
    "thalamus-harness-module pi_hosted::tests::real::say_live::real_pi_answer_check_prompts_say_in_the_same_run",
    "thalamus-harness-module pi_hosted::tests::real::live_join::real_pi_records_live_join_with_live_ids",
    "thalamus-harness-module pi_hosted::tests::real::live_join::real_pi_records_live_join_without_live_ids",
    # Real Pi and a slow loopback model: an ordered subscriber gets each piece of a reply
    # as soon as a plain one does.
    "thalamus-harness-module pi_hosted::tests::real::ordered_pace::real_pi_the_ordered_feed_keeps_the_plain_feeds_pace",
    "thalamus-harness-module pi_hosted::tests::real::read_tool::real_pi_read_tool_session_read",
    "thalamus-harness-module pi_hosted::tests::real::real_hosted_pi_sends_a_datetime_notice",
    "thalamus-harness-module pi_hosted::tests::real::real_hosted_pi_head_runs_a_run_without_a_variant_at_the_default_level_after_a_restart",
    "thalamus-harness-module pi_hosted::tests::real::real_hosted_pi_head_refuses_a_variant_its_model_cant_run",
    # Held turn-end steers start their own run, including after a restart between the
    # verified clear and prompt; taken steers and ordinary queued sends keep their rules.
    "thalamus-harness-module pi_hosted::tests::real::real_hosted_pi_head_runs_a_steer_its_turn_ended_without_at_once",
    "thalamus-harness-module pi_hosted::tests::real::real_hosted_pi_head_runs_a_kept_steer_once_after_a_restart",
    "thalamus-harness-module pi_hosted::tests::real::turn_end::real_hosted_pi_head_a_turn_end_steer_starts_its_own_run_without_another_send",
    "thalamus-harness-module pi_hosted::tests::real::turn_end::real_hosted_pi_head_two_untaken_steers_at_stop_start_one_ordered_run",
    "thalamus-harness-module pi_hosted::tests::real::turn_end::real_hosted_pi_head_a_taken_steer_stays_with_the_ending_run",
    "thalamus-harness-module pi_hosted::tests::real::turn_end::real_hosted_pi_handled_input_ends_a_listed_head_send",  # Needs real Pi, Node, and Python.
    "thalamus-harness-module pi_hosted::tests::real::turn_end::real_pi_turn_ended_run_references_match_session_read",
    "thalamus-harness-module pi_hosted::tests::real::turn_end::real_hosted_pi_content_refusal_keeps_the_biology_subject",
    "thalamus-harness-module pi_hosted::tests::real::turn_end::real_hosted_pi_handled_input_ends_an_on_demand_worker_send",  # Needs real Pi, Node, and Python.
    "thalamus-harness-module pi_hosted::tests::real::turn_end::real_hosted_pi_handled_input_refuses_a_steer_and_a_steer_replayed_after_stop",  # Needs real Pi, Node, and Python.
    "thalamus-harness-module pi_hosted::tests::real::turn_end::real_hosted_pi_head_extension_abort_does_not_end_its_process",  # Needs real Pi, Node, and Python.
    "thalamus-harness-module pi_hosted::tests::real::turn_end::real_hosted_pi_head_a_queued_send_still_waits_for_the_ending_run",
    # The same setup with the module's vault relay and a stand-in vault behind it: the
    # head's stand-in auth plugin reads its share through the accessor the extension
    # installs, gets the vault's receipt field for field and not_found outside its share.
    "thalamus-harness-module pi_hosted::tests::real::real_hosted_pi_heads_auth_plugin_reads_its_share_through_the_vault_relay",
    "thalamus-harness-module pi_hosted::tests::real::sign_in_plugins::real_hosted_pi_loads_sealed_sign_in_plugins_and_relays_credentials",
    "thalamus-harness-module pi_hosted::tests::real::sign_in_plugins::real_hosted_pi_serves_lists_the_catalog_without_an_attached_head",
    # A model list withdrawn between and during turns, with the sign-in packages that check
    # it: our hooks refuse the next request, and so does a sign-in plugin on its own.
    "thalamus-harness-module pi_hosted::tests::real::sign_in_plugins::real_hosted_pi_sends_nothing_after_its_model_catalog_is_withdrawn",
    "thalamus-harness-module pi_hosted::tests::real::sign_in_plugins::real_hosted_pi_sign_in_plugins_refuse_a_withdrawn_catalog_themselves",
    "thalamus-harness-module runner::tests_opencode2_real::catalog_withdrawn_sends::real_opencode2_sends_nothing_after_its_model_catalog_is_withdrawn",
    # These also need the four published OpenCode sign-in packages, as STRUCTURE.md says.
    "thalamus-harness-module runner::import::tests_real::opencode2::installed::real_opencode2_import_goes_on_once_opencode_is_installed",
    "thalamus-harness-module runner::tests_opencode2_real::installed::real_opencode2_chat_goes_on_once_it_is_installed_updated_and_removed",
    "thalamus-harness-module runner::tests_opencode2_real::installed::real_opencode2_runs_on_the_sign_ins_the_vault_holds_now",
    "thalamus-harness-module runner::tests_opencode2_real::installed::real_opencode2_sends_no_claude_turn_without_a_claude_sign_in",
    "thalamus-harness-module runner::tests_opencode2_real::installed::real_opencode2_that_the_person_installed_is_copied_and_left_alone",
    # The real ChatGPT sign-in plugin meets the account's usage limit in the middle of a
    # turn: the turn waits for a saved reset and goes on, or ends when routing has no
    # account. Pi's WebSocket pair needs pi-openai-auth 1.32.1 or later.
    "thalamus-harness-module runner::tests_opencode2_real::saved_reset::real_opencode2_chatgpt_priority_changes_take_the_new_view",
    "thalamus-harness-module runner::tests_opencode2_real::saved_reset::real_opencode2_chatgpt_asks_for_an_account_with_a_newly_picked_model",
    "thalamus-harness-module runner::tests_opencode2_real::saved_reset::real_opencode2_chatgpt_asks_again_when_a_picked_model_is_refused",
    "thalamus-harness-module pi_hosted::tests::real::sign_in_plugins::saved_reset::real_hosted_pi_chatgpt_priority_changes_take_the_new_view",
    "thalamus-harness-module runner::tests_opencode2_real::saved_reset::real_opencode2_chatgpt_turn_waits_for_a_saved_reset_and_goes_on",
    "thalamus-harness-module runner::tests_opencode2_real::saved_reset::real_opencode2_chatgpt_turn_with_no_account_left_ends_on_its_limit",
    "thalamus-harness-module pi_hosted::tests::real::sign_in_plugins::saved_reset::real_hosted_pi_chatgpt_turn_waits_for_a_saved_reset_and_goes_on",
    "thalamus-harness-module pi_hosted::tests::real::sign_in_plugins::saved_reset::real_hosted_pi_chatgpt_turn_with_no_account_left_ends_on_its_limit",
    "thalamus-harness-module pi_hosted::tests::real::sign_in_plugins::saved_reset::real_hosted_pi_chatgpt_turn_over_http_waits_for_a_saved_reset_and_goes_on",
    "thalamus-harness-module pi_hosted::tests::real::sign_in_plugins::saved_reset::real_hosted_pi_chatgpt_turn_over_http_with_no_account_left_ends_on_its_limit",
    "thalamus-harness-module pi_hosted::supervise::catalog::tests::real_pi_catalog_lists_scoped_sign_in_models_and_recovers_after_timeout",
    "thalamus-harness-module pi_hosted::tests::real::sign_in_plugins::real_hosted_pi_catalog_probe_stops_while_models_are_pending",
    "thalamus-harness-module pi_hosted::supervise::catalog::tests::real_pi_catalog_ready_notices_refresh_the_serves_list",
    # New models from the online lists: in a running head, and in a Pi started only for its
    # list. A file stands in for pi.dev.
    "thalamus-harness-module pi_hosted::tests::real::online_models::real_hosted_pi_learns_a_new_model_and_the_module_lists_it",
    "thalamus-harness-module pi_hosted::tests::real::sign_in_plugins::real_hosted_pi_applies_a_changed_claude_limit_without_restarting",
    "thalamus-harness-module pi_hosted::supervise::catalog::repeat_tests::real_pi_started_for_its_list_offers_a_model_released_after_it",
    "thalamus-harness-module pi_hosted::tests::real::sign_in_plugins::real_hosted_pi_paid_platform_serves_lists_the_exact_catalog_models",
    "thalamus-harness-module pi_hosted::tests::real::sign_in_plugins::real_hosted_pi_runs_google_models_on_claustrums_google_platform_provider",
    # The same setup with a stand-in auth plugin that reports a 429 as `exhausted` through
    # the extension's routing accessor: with no admission on Pi the relay drops the report,
    # and the run keeps Pi's own error.
    "thalamus-harness-module pi_hosted::tests::real::real_hosted_pi_head_limit_report_without_an_admission_leaves_pis_error",
    "thalamus-harness-module pi_hosted::tests::real::real_hosted_pi_head_a_refusal_told_to_the_plugin_ends_the_run_as_an_account_wait",
    "thalamus-harness-module pi_hosted::tests::real::real_hosted_pi_reports_host_retry_wait",
    # THALAMUS_OPENCODE2_BIN and python3 (loopback model): the module starts the
    # shared OpenCode 2 server, creates sessions, runs turns with each session's own plan
    # tools, and reads them back.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_session_runs_a_turn_and_stores_it",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_turn_ended_run_references_match_session_read",
    # These also need the other OpenCode release in THALAMUS_OPENCODE2_COMPARE_BIN.
    "thalamus-harness-module runner::tests_opencode2_real::binary_versions::real_opencode2_move_formats_follow_the_file_only_when_no_server_runs",
    "thalamus-harness-module runner::tests_opencode2_real::binary_versions::real_opencode2_omits_empty_signature_on_a_custom_anthropic_provider",
    "thalamus-harness-module runner::tests_opencode2_real::binary_versions::real_opencode2_reopens_on_the_other_binary_without_changing_request_bytes",
    "thalamus-harness-module runner::tests_opencode2_real::binary_versions::real_opencode2_responses_adds_only_status_to_a_replayed_tool_call",
    "thalamus-harness-module runner::tests_opencode2_real::binary_versions::real_opencode2_responses_image_rollback_changes_only_default_detail",
    "thalamus-harness-module runner::tests_opencode2_real::binary_versions::real_opencode2_responses_replays_tool_calls_without_changing_request_bytes",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_refused_connect_ends_without_backoff",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_cut_after_http_200_ends_with_backoff",
    "thalamus-harness-module opencode2::servers::tests::real_opencode2_enabling_workers_keeps_the_held_heads_server",
    "thalamus-harness-module runner::tests_opencode2_real::plugin_loader::real_opencode2_plugin_loader_keeps_the_host_and_names_the_new_version",
    "thalamus-harness-module runner::tests_opencode2_real::plugin_loader::real_opencode2_plugin_loader_starts_with_the_vault_relay_on",
    "thalamus-harness-module runner::tests_opencode2_real::plugin_loader::real_opencode2_deployment_turn_with_placed_and_bundled_plugins",
    "thalamus-harness-module runner::tests_opencode2_real::plugin_loader::real_opencode2_plugin_loader_failed_location_is_not_delivered_as_host_unavailable",
    "thalamus-harness-module runner::tests_opencode2_real::plugin_loader::real_opencode2_plugin_loader_refuses_a_fork_question_without_an_active_loader",
    "thalamus-harness-module pi_hosted::tests::real::plugin_loader::real_hosted_pi_plugin_loader_launches_the_fixed_entry_and_runs_a_turn",
    "thalamus-harness-module pi_hosted::tests::real::plugin_loader::real_hosted_pi_deployment_turn_with_placed_and_bundled_extensions",
    "thalamus-harness-module runner::tests_opencode2_real::photo_below_fresh_marker::real_opencode2_first_request_after_a_marker_on_a_fresh_server_keeps_the_photo",
    "thalamus-harness-module runner::tests_opencode2_real::plugin_loader_versions::real_opencode2_a_photo_below_a_marker_survives_a_fresh_server_and_a_plugin_switch",
    "thalamus-harness-module runner::tests_opencode2_real::plugin_loader_versions::real_opencode2_real_loader_switch_between_turns_preserves_requests",
    "thalamus-harness-module runner::tests_opencode2_real::plugin_loader_versions::real_opencode2_real_loader_switch_with_a_held_tool_delivers_once",
    "thalamus-harness-module runner::tests_opencode2_real::plugin_loader_versions::real_opencode2_real_loader_broken_version_keeps_a_and_imports_once",
    "thalamus-harness-module runner::tests_opencode2_real::plugin_loader_versions::real_opencode2_real_loader_three_versions_complete",
    "thalamus-harness-module runner::tests_opencode2_real::plugin_loader_versions::real_opencode2_real_loader_without_a_version_cannot_run_tools",
    "thalamus-harness-module pi_hosted::tests::real::plugin_loader::real_hosted_pi_real_loader_switch_at_run_start_preserves_requests",
    "thalamus-harness-module pi_hosted::tests::real::plugin_loader::real_hosted_pi_real_loader_broken_version_keeps_a",
    "thalamus-harness-module pi_hosted::tests::real::plugin_loader::real_hosted_pi_real_loader_fork_after_switch",
    # The creating send must pass its plan's hook before the real host asks the model.
    "thalamus-harness-module runner::tests_opencode2_real::first_send_hooks::real_opencode2_first_send_runs_pre_user_before_the_provider_request",
    "thalamus-harness-module runner::tests_opencode2_real::send_answers_early::real_opencode2_first_send_answers_pending_then_runs_the_turn",
    "thalamus-harness-module runner::tests_opencode2_real::send_answers_early::real_opencode2_hold_wins_a_delayed_handover_then_wakes_one_turn",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_sessions_each_get_their_own_plan_tools",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_stores_argument_errors_with_the_plan_tool_name",
    # session.plan_view on real OpenCode 2: the view against what the model was sent, a
    # pending change and its note, and the view after it applies.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_plan_view_is_what_the_model_was_sent",
    # Each message's part numbers in the runner's index, on each real host (OpenCode 2 in
    # THALAMUS_OPENCODE2_BIN, Pi in PI_BIN, Claude Code in THALAMUS_CLAUDE_CODE_BIN, each
    # with python3): after turns that call tools, every message's row holds the numbers
    # mapping the whole session gives it.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_the_index_numbers_each_message_as_the_whole_read",
    "thalamus-harness-module runner::tests_opencode2_real::number_fill::real_opencode2_number_fill_skips_idle_rows_from_real_tool_turns",
    "thalamus-harness-module runner_tests::runner_compaction_numbers_tests::real_pi_the_index_numbers_each_message_as_the_whole_read",
    "thalamus-harness-module runner::tests_claude_code_real::real_claude_code_the_index_numbers_each_message_as_the_whole_read",
    # The fill of old part numbers on each real host (same binaries): the rows up to a cut
    # halfway through a session are deleted, the fill reads those messages' bodies back from
    # the host and writes their rows, and every page below the cut, read as a provider's
    # read before that window is, equals the whole read's entries.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_pages_below_a_cut_are_the_whole_reads_after_the_fill",
    "thalamus-harness-module runner_tests::runner_compaction_numbers_tests::real_pi_pages_below_a_cut_are_the_whole_reads_after_the_fill",
    "thalamus-harness-module runner::tests_claude_code_real::real_claude_code_pages_below_a_cut_are_the_whole_reads_after_the_fill",
    # Agent streams on each real host (OpenCode 2 in THALAMUS_OPENCODE2_BIN, Pi in PI_BIN,
    # Claude Code in THALAMUS_CLAUDE_CODE_BIN, each with python3): a head streamed to a
    # stand-in session door through turns with a tool call and an edit, its harness data
    # deleted and rebuilt from the stream, and its next model request byte for byte the
    # one sent before; and an OpenCode 2 turn that completes while the door answers nothing.
    "thalamus-harness-module runner::tests_opencode2_real::agent_streams::real_opencode2_session_is_rebuilt_exactly_from_its_stream",
    "thalamus-harness-module runner::tests_opencode2_real::agent_streams::real_opencode2_quick_session_comes_back_by_itself",
    "thalamus-harness-module runner::tests_opencode2_real::agent_streams::real_opencode2_a_turn_never_waits_on_a_stalled_stream",
    "thalamus-harness-module runner::tests_opencode2_real::agent_streams::real_opencode2_agent_data_freeze_blocks_send_until_abort",
    "thalamus-harness-module runner::tests_opencode2_real::agent_streams::real_opencode2_moves_between_servers_and_renders_the_same_next_request",
    "thalamus-harness-module runner::tests_opencode2_real::agent_streams::real_opencode2_move_with_registered_name_preserves_next_request",
    "thalamus-harness-module runner::tests_opencode2_real::agent_streams::real_opencode2_rebuilds_after_return_and_renders_the_same_next_request",
    "thalamus-harness-module runner::tests_opencode2_real::agent_streams::real_opencode2_rebuilds_after_return_without_a_spending_tracker",
    "thalamus-harness-module pi_head::open::tests::agent_streams::real_pi_agent_data_freeze_blocks_send_until_abort",
    "thalamus-harness-module runner::tests_claude_code_real::agent_streams::real_claude_code_agent_data_freeze_blocks_send_until_abort",
    "thalamus-harness-module pi_hosted::tests::real::on_demand::real_pi_moves_between_folders_and_renders_the_same_next_request",
    "thalamus-harness-module pi_hosted::tests::real::on_demand::real_pi_follows_folder_then_moves_to_another_computer",
    "thalamus-harness-module pi_hosted::tests::real::on_demand::real_pi_move_with_registered_name_preserves_next_request",
    "thalamus-harness-module pi_hosted::tests::real::on_demand::real_pi_rebuilds_after_return_and_renders_the_same_next_request",
    "thalamus-harness-module runner::tests_claude_code_real::agent_streams::real_claude_code_move_preserves_next_request_except_device_id",
    "thalamus-harness-module runner::tests_claude_code_real::agent_streams::real_claude_code_move_with_registered_name_preserves_next_request",
    "thalamus-harness-module runner::tests_claude_code_real::agent_streams::real_claude_code_rebuilds_after_return_preserving_request_except_device_id",
    # A moved session's history taken in from its rows file on OpenCode 2 (in
    # THALAMUS_OPENCODE2_BIN, with python3): the index a server intake stores, no page of
    # the session listed, a file the server disagrees with refused, and an intake stopped
    # midway resumed after a restart.
    "thalamus-harness-module runner::tests_opencode2_real::moved_rows::real_opencode2_a_moved_rows_file_is_taken_in_as_a_server_intake_would",
    "thalamus-harness-module runner::tests_opencode2_real::moved_rows::real_opencode2_a_moved_rows_file_the_server_disagrees_with_is_refused",
    "thalamus-harness-module runner::tests_opencode2_real::moved_rows::real_opencode2_a_moved_rows_intake_stopped_midway_goes_on_after_a_restart",
    # A probe, not a regression test (OpenCode 2 in THALAMUS_OPENCODE2_BIN, python3 and ss,
    # Linux): a long session's event log replayed through session.subscribe while ordinary
    # reads go through the server's holder, counting the holder's connections, TIME_WAIT
    # sockets and failed reads, with all but a few ephemeral ports taken in some phases.
    "thalamus-harness-module runner::tests_opencode2_real::subscribe_replay_reach::real_opencode2_probe_subscribe_replay_and_the_holders_connections",
    "thalamus-harness-module runner::tests_opencode2_real::oversized_event::real_opencode2_an_oversized_person_message_only_wakes_its_session",
    "thalamus-harness-module pi_head::open::tests::agent_streams::real_pi_session_file_is_rebuilt_exactly_from_its_stream",
    # Pi in PI_BIN with python3: the module's store a turn ahead of a Pi session file
    # rebuilt from its stream, as a restore can leave it. The extension's resync succeeds,
    # the runner serves the history the file holds and raises its history version once
    # (the counter readers watch to learn that earlier history was rewritten, as after an
    # undo), and the repeated turn's request is byte for byte the one the file gave before.
    "thalamus-harness-module pi_head::open::tests::agent_streams::real_pi_resyncs_a_store_a_turn_ahead_of_its_rebuilt_session_file",
    # Pi in PI_BIN with python3: a session file holding a call no result row answers, a
    # prompt after it. Pi sends the model "No result provided" for it, the provider is
    # served the call as that error rather than as running, and a view cutting through it
    # is accepted.
    "thalamus-harness-module pi_head::open::tests::intake::real_pi_a_call_closed_without_a_result_is_served_as_an_error_and_can_be_cut",
    "thalamus-harness-module runner::tests_claude_code_real::agent_streams::real_claude_code_session_file_is_rebuilt_exactly_from_its_stream",
    "thalamus-harness-module runner::tests_claude_code_real::agent_streams::real_claude_code_quick_session_comes_back_by_itself",
    # The same after the computer was lost and its user has another home folder on the new one.
    "thalamus-harness-module runner::tests_claude_code_real::agent_streams::real_claude_code_session_comes_back_on_another_computer",
    "thalamus-harness-module runner::tests_claude_code_real::agent_streams::real_claude_code_moved_session_comes_back_on_another_computer",
    "thalamus-harness-module runner::tests_claude_code_real::agent_streams::real_claude_code_follows_folder_then_moves_to_another_computer",
    "thalamus-harness-module runner::tests_opencode2_real::agent_streams::real_opencode2_session_comes_back_on_another_computer",
    "thalamus-harness-module runner::tests_opencode2_real::agent_streams::real_restore_keeps_both_local_opencode_and_claude_chats",
    "thalamus-harness-module runner::tests_opencode2_real::agent_streams::real_opencode2_moved_session_comes_back_on_another_computer",
    # A store backup from before a move or from when the chat was away, with real native files.
    "thalamus-harness-module runner::tests_claude_code_real::agent_streams::real_claude_code_restored_open_copy_allows_the_move_back",
    "thalamus-harness-module runner::tests_claude_code_real::agent_streams::real_claude_code_restored_closed_copy_opens_with_its_new_history",
    "thalamus-harness-module runner::tests_opencode2_real::agent_streams::real_opencode2_restored_open_copy_allows_the_move_back",
    "thalamus-harness-module runner::tests_opencode2_real::agent_streams::real_opencode2_restored_closed_copy_opens_with_its_new_history",
    "thalamus-harness-module pi_hosted::tests::real::on_demand::real_pi_session_comes_back_on_another_computer",
    "thalamus-harness-module pi_hosted::tests::real::on_demand::real_pi_moved_session_comes_back_on_another_computer",
    "thalamus-harness-module antigravity::host::tests_real::restored_journal::real_antigravity_a_chat_comes_back_on_another_computer",
    # A GPT session admits a plan offering apply_patch and write but no edit. Its
    # apply_patch call runs in the module, and the model gets the result without a prompt.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_plan_without_edit_runs_its_apply_patch",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_session_renders_its_compaction_view",
     "thalamus-harness-module runner::tests_opencode2_real::auth_plugins::real_opencode2_auth_plugins_update_and_rollback_keep_the_server",
     "thalamus-harness-module opencode2::auth_plugins::tests::real_opencode2_relay_grant_matches_the_servers_configured_plugins",
     "thalamus-harness-module opencode2::auth_plugins::tests::real_opencode2_sign_in_update_gets_a_grant_for_only_the_plugins_it_checks",
    "thalamus-harness-module runner::tests_opencode2_real::auth_plugins::real_opencode2_auth_plugins_update_in_place_on_a_server_launched_before_the_sidecar",
    "thalamus-harness-module runner::tests_opencode2_real::auth_plugins::real_opencode2_auth_plugins_failed_load_keeps_config_and_names_health",
    "thalamus-harness-module runner::tests_opencode2_real::auth_plugins::real_opencode2_auth_plugins_interrupted_commit_rewrites_the_earlier_config",
    "thalamus-harness-module runner::tests_opencode2_real::auth_plugins::real_opencode2_start_removes_only_proven_gone_sign_in_check_roots",
    "thalamus-harness-module runner::tests_opencode2_real::view_window::real_opencode2_undo_view_reopens_an_earlier_cut_without_a_whole_read",
    # OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN: an undo behind the applied view's cut
    # refuses the view by name, the next view applies, and no read starts at the
    # session's start.
    "thalamus-harness-module runner::tests_opencode2_real::view_window::real_opencode2_an_undo_behind_the_cut_refuses_the_view_and_the_next_view_applies",
    # OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN and python3: a view edits real
    # image-bearing tool results, including kept rows restored below a marker.
    "thalamus-harness-module runner::tests_opencode2_real::tool_result_views::real_opencode2_tool_result_view_replaces_output_then_removes_attachments",
    "thalamus-harness-module runner::tests_opencode2_real::tool_result_views::real_opencode2_tool_result_view_removes_attachments_only",
    "thalamus-harness-module runner::tests_opencode2_real::tool_result_views::real_opencode2_tool_result_view_replaces_output_only",
    "thalamus-harness-module runner::tests_opencode2_real::tool_result_views::real_opencode2_tool_result_view_replaces_output_then_keeps_one_attachment",
    "thalamus-harness-module runner::tests_opencode2_real::tool_result_views::real_opencode2_tool_result_view_restores_both_edits_below_a_marker",
    # The prompt-size reading a notice carries names the view its request was rendered
    # with, and still names the older view while a request rendered under a newer one is
    # in flight (`Conditions.last_prompt_view`).
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_reading_names_the_view_its_request_rendered_with",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_every_row_kind_reads_a_part_digest_per_part_and_old_records_are_replaced",
    # A step whose thinking is billed only inside its output tokens (OpenCode 2 stores
    # `reasoning: 0`) reads on the provider's page with a reasoning estimate, the output
    # less its counted reply, and the page and every notice carrying token counts name the
    # tokenizer that counted them (`token_family`).
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_pages_carry_a_steps_reasoning_estimate",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_scenario_copies_keep_numbering_and_isolate_turns",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_head_starts_without_a_turn_and_takes_its_first_send",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_start_requires_an_existing_project_root",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_start_refused_after_launch_leaves_no_session_it_created",
    # A head moved in with a long history is adopted within a few seconds while its
    # history is still being taken in, and the history then arrives whole and in order.
    # The head and a send after adopt answer within a few seconds too, and the send's run
    # starts after the whole history and completes.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_adopt_answers_while_a_long_history_is_taken_in",
    # Adoption starts a dormant server and reads the imported history before the first send.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_adoption_starts_a_dormant_server_and_reads_imported_history",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_plan_change_applies_at_the_next_run",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_step_cause_digests_follow_plan_content",
    # A session started without a compaction provider gains one by a plan change: the
    # next run sends Setup to it for the history already there, and its view renders after.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_refresh_adds_a_compaction_provider",
    # The same server, with the stand-in also answering Anthropic Messages under Claude ids:
    # a plan change waiting as a note keeps each request's system text and tools byte for
    # byte, across runs and a module restart, until a flush applies it; on a provider route
    # with no way to carry a note mid-conversation (no in-array system message or developer
    # item), a system-text change applies at the next run's start and a tools-only one
    # waits; a model change applies a waiting change.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_plan_change_waits_as_a_note_until_its_reconcile_point",
    "thalamus-harness-module runner::tests_opencode2_real::plan_mid_run::real_opencode2_mid_run_plan_applies_at_the_first_history_change",
    "thalamus-harness-module runner::tests_opencode2_real::plan_mid_run::real_opencode2_mid_run_plan_request_matches_after_the_durable_write_and_restart",
    "thalamus-harness-module runner::tests_opencode2_real::plan_mid_run::real_opencode2_mid_run_plan_waits_when_the_first_change_is_in_the_lookback",
    "thalamus-harness-module runner::tests_opencode2_real::plan_mid_run::real_opencode2_mid_run_plan_applies_at_the_next_view_even_when_it_keeps_history",
    "thalamus-harness-module runner::tests_opencode2_real::plan_note_undo::real_opencode2_plan_note_undo_preserves_the_request_prefix",
    "thalamus-harness-module runner::tests_opencode2_real::agent_streams::real_opencode2_follows_folder_then_moves_to_another_computer",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_route_without_a_note_form_holds_system_and_tool_changes",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_model_change_applies_a_waiting_plan_change",
    # A waiting change that adds a tool installs at a run's first request: admission registers it.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_waiting_change_that_adds_a_tool_installs_at_a_runs_first_request",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_tool_change_strips_earlier_signed_reasoning",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_tool_change_strips_earlier_signed_reasoning_under_a_view",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_records_the_pages_apps_read",
    # A tool call held by its provider when the module crashes and its server stops with it
    # ends the run interrupted; the late result reaches the session once as the call's
    # notice, and the call reaches the provider exactly once.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_held_tool_call_survives_a_module_restart",
    # Across a restart that keeps the server, a held call takes its late result as its own
    # result and the turn goes on.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_held_tool_call_survives_a_restart_keeping_its_server",
    # A call on its way into the module when its server is killed never runs: the run
    # takes its cut step again, and a late execute of the cut step is refused.
    "thalamus-harness-module runner::tests_opencode2_real::abandoned_reply::call_on_its_way::real_opencode2_a_call_on_its_way_in_at_a_kill_never_runs",
    "thalamus-harness-module runner::tests_opencode2_real::abandoned_reply::call_on_its_way::real_opencode2_a_call_let_in_after_its_step_was_cut_never_runs",
    "thalamus-harness-module runner::tests_opencode2_real::abandoned_reply::call_on_its_way::real_opencode2_a_call_let_in_before_the_resumed_step_never_runs",
    # An undelivered mutating tool gets its withdrawal result on the same server after a restart.
    "thalamus-harness-module runner::tests_opencode2_real::dispatched_at_restart::real_opencode2_an_undelivered_dispatch_is_answered_after_restart",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_records_run_endings",
    "thalamus-harness-module runner::tests_opencode2_real::quick_session_direct::real_opencode2_records_quick_session_direct",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_writes_a_marker_at_a_cut_and_requests_keep_their_messages",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_photo_below_a_marker_survives_a_server_restart",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_reads_pages_larger_than_one_reply",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_held_tool_call_completes_with_its_late_result",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_held_tool_call_outlives_five_minutes",
    # THALAMUS_OPENCODE2_BIN (OpenCode 2.4.3) or PI_BIN (the pinned Pi), and python3: the
    # person's steer hands back a waiting call, whose late result then comes as a notice,
    # and `session.stop_all` ends the turn and asks every provider to stop.
    "thalamus-harness-module runner_tests::runner_tests_call_yield::real_opencode2_the_persons_steer_hands_back_a_waiting_call",
    "thalamus-harness-module runner_tests::runner_tests_call_yield::real_opencode2_a_persons_steer_hands_back_a_call_that_starts_later",
    "thalamus-harness-module runner_tests::runner_tests_call_yield::real_opencode2_stop_all_ends_the_turn_and_stops_every_provider",
    "thalamus-harness-module runner_tests::runner_tests_call_yield::real_pi_the_persons_steer_hands_back_a_waiting_call",
    "thalamus-harness-module runner_tests::runner_tests_call_yield::real_pi_a_persons_steer_hands_back_a_call_that_starts_later",
    "thalamus-harness-module runner_tests::runner_tests_call_yield::real_pi_a_steer_hands_back_a_waiting_call_only_once_pi_holds_it",
    "thalamus-harness-module runner_tests::runner_tests_call_yield::real_pi_stop_all_ends_the_turn_and_stops_every_provider",
    # The same hosts: the scope owner's urgent message (`yield: true`) hands back a waiting
    # call with reason `urgent_notice`, whose late result then comes as a notice.
    "thalamus-harness-module runner_tests::runner_tests_call_yield::real_opencode2_the_owners_urgent_message_hands_back_a_waiting_call",
    "thalamus-harness-module runner_tests::runner_tests_call_yield::real_pi_the_owners_urgent_message_hands_back_a_waiting_call",
    # The same hosts: a run waits for a call that its provider holds and goes on with the
    # late answer, or a message lets the call go.
    "thalamus-harness-module runner_tests::runner_tests_held_calls::real_opencode2_a_held_call_waits_for_its_late_answer",
    "thalamus-harness-module runner_tests::runner_tests_held_calls::real_opencode2_a_message_lets_a_held_call_go",
    "thalamus-harness-module runner_tests::runner_tests_held_calls::real_opencode2_an_urgent_message_lets_a_held_call_go",
    "thalamus-harness-module runner_tests::runner_tests_held_calls::real_pi_a_held_call_waits_for_its_late_answer",
    "thalamus-harness-module runner_tests::runner_tests_held_calls::real_pi_a_message_lets_a_held_call_go",
    # The same hosts: a send's temperature is in the model requests of its own run only.
    "thalamus-harness-module runner_tests::runner_tests_temperature::real_opencode2_a_sends_temperature_reaches_its_own_run_only",
    "thalamus-harness-module runner_tests::runner_tests_temperature::real_pi_a_sends_temperature_reaches_its_own_run_only",
    # OpenCode 2.6.0 or later: a run that reasons against OpenAI's deadline.
    "thalamus-harness-module runner::tests_opencode2_real::persistent::real_opencode2_a_persistent_run_reasons_against_a_deadline",
    # PI_BIN (the pinned Pi) and python3: a Stop while a plan tool call is out answers within
    # seconds, rather than waiting on Pi's next model step until its deadline.
    "thalamus-harness-module runner_tests::runner_tests_call_yield::real_pi_stop_with_a_tool_call_out_ends_the_turn_promptly",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_reads_on_an_idle_session_cost_a_few_messages",
    # A model request whose newest message the runner already stores asks the server
    # nothing before its step is answered; one whose newest message isn't stored yet
    # brings the session's messages in first.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_step_with_nothing_new_asks_the_server_nothing",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_routes_retry_after_a_stop_answers_the_same_and_commits_nothing_twice",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_report_queued_while_the_module_was_away_is_applied_once",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_the_vault_accessor_reads_and_watches_across_a_module_restart",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_server_adopted_late_reaches_the_vault_with_the_kept_token",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_replay_reads_tool_calls_by_page",
    # Display rows and reads with display facts give each OpenCode 2 call the same times.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_display_rows_and_reads_agree_on_each_calls_times",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_refused_step_ends_its_run_without_a_model_call",
    # A moved head whose applied view was dropped, and a request over the model's window
    # whose ride brought no view, end `compaction_unavailable` with no model request.
    "thalamus-harness-module runner::tests_opencode2_real::compaction_moved::real_opencode2_a_moved_head_whose_view_was_dropped_sends_the_model_nothing",
    "thalamus-harness-module runner::tests_opencode2_real::compaction_moved::real_opencode2_a_request_estimated_over_the_window_goes_out",
    # A moved head refuses views that cut before its move's cut, and OpenCode writes no
    # marker at the cut of a view dropped after the marker was asked for.
    "thalamus-harness-module runner::tests_opencode2_real::compaction_moved::real_opencode2_a_moved_head_refuses_views_that_cut_before_its_move",
    "thalamus-harness-module runner::tests_opencode2_real::compaction_moved::real_opencode2_a_marker_whose_view_was_dropped_before_opencode_wrote_it_is_not_written",
    # A turn OpenCode itself fails after a model step, with a send queued behind it, ends
    # `error` with OpenCode's message within seconds, and the queued run completes; so
    # does a person's turn on a head, which has no send behind it.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_turn_opencode_failed_ends_its_run_with_the_error",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_persons_turn_opencode_failed_ends_its_run_with_the_error",
    # A steer that leads to one more model request the provider refuses before any stream
    # event ends the steered run `error` with the provider's message, the steer delivered once.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_steered_turn_whose_extra_request_fails_ends_with_the_error",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_subscription_carries_typed_run_message_and_tool_events",
    "thalamus-harness-module runner::tests_opencode2_real::say_live::real_opencode2_say_live_and_read",
    "thalamus-harness-module runner::tests_opencode2_real::say_live::real_opencode2_answer_check_aborts_the_native_retry_before_ending",
    "thalamus-harness-module runner::tests_opencode2_real::say_live::real_opencode2_answer_check_an_older_say_does_not_answer_the_steer",
    "thalamus-harness-module runner::tests_opencode2_real::say_live::real_opencode2_answer_check_prompts_say_in_the_same_run",
    "thalamus-harness-module runner::tests_opencode2_real::live_join::real_opencode2_records_live_join_during_reasoning",
    "thalamus-harness-module runner::tests_opencode2_real::live_join::real_opencode2_records_live_join_during_text",
    # The same server and a slow loopback model: an ordered subscriber gets each piece of a
    # reply as soon as a plain one does, also when a block's words overtake its start.
    "thalamus-harness-module runner::tests_opencode2_real::ordered_pace::real_opencode2_the_ordered_feed_keeps_the_plain_feeds_pace",
    "thalamus-harness-module runner::tests_opencode2_real::ordered_pace::real_opencode2_the_ordered_feed_keeps_pace_when_starts_come_late",
    "thalamus-harness-module runner::tests_opencode2_real::read_tool::real_opencode2_read_tool_session_read",
    # The same server: a running tool call's start reaches a subscriber while the call
    # runs, before its finish, and a replay from the start taken mid-call carries it.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_running_calls_start_reaches_subscribers_while_it_runs",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_live_call_starts_with_the_same_schema_pin_as_replay",
    # The same server: a call its run's owner stopped while its provider held it finishes
    # `cancelled` live, reads `failed` on run.tool_calls, and `unanswered: cancelled` on
    # its tool time and display row.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_call_a_caller_stopped_finishes_cancelled",
    # The same server: a live attach while a call runs first replays the running step's
    # controls (its reply's start and the call's start) before the display snapshot, and
    # a live attach with the run over replays nothing.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_live_attach_mid_call_replays_the_steps_controls",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_session_survives_a_module_restart",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_honours_run_limits",
    "thalamus-harness-module runner::tests_opencode2_real::abandoned_reply::real_opencode2_cut_call_continues_and_three_cut_steps_end_run",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_tool_result_send_rides_the_next_tool_result",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_rides_receipt_names_the_message_that_holds_the_result",
    # The same server: a head held and idle is exported for its move to Broca, as the
    # server's own export beside a side file of its sends; a waiting send or a running
    # turn refuses the export with nothing written.
    "thalamus-harness-module runner::export::tests_opencode2_real::real_opencode2_head_exports_for_broca",
    # The same server: a send listing tool_result before steer and idle_start, accepted
    # while a plan call is held, rides that call's result instead of being steered in,
    # and a run lists its tool calls from its stored replies.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_send_listing_tool_result_first_rides_the_held_calls_result",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_runs_tool_calls_are_listed",
    "thalamus-harness-module runner::tests_opencode2_real::tool_versions::real_opencode2_tool_versions",
    "thalamus-harness-module runner::tests_opencode2_real::structured_output::real_opencode2_structured_output_freezes_tools_and_records_the_submit_lane",
    "thalamus-harness-module runner::tests_opencode2_real::structured_output::real_opencode2_provider_step_pair",
    "thalamus-harness-module runner::tests_opencode2_real::structured_output::real_opencode2_tool_repetition_guidance_reaches_the_model",
    "thalamus-harness-module runner::tests_opencode2_real::structured_output::real_opencode2_tool_cycle_guidance_reaches_the_model_on_result_seven",
    # Each tag a user row shows names the row's own text by its place in the contract's
    # OpenCode 2 projection (skill text first, then the row's text, then files), for
    # prompts the runner sends and for a person's messages sent through the apps.
    "thalamus-harness-module runner::tests_opencode2_real::attest::real_opencode2_attest_cites_user_rows_by_their_projected_part",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_persons_text_file_reaches_the_model_as_numbered_text",
    # The same server: a turn of two model steps queues one step hint per step, with the
    # token counts OpenCode stored, ahead of the turn's end.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_two_step_turn_publishes_a_step_hint_per_step",
    "thalamus-harness-module runner::tests_opencode2_real::stopped_usage::real_opencode2_stopped_usage_distinguishes_the_first_token_boundary",
    # The same server: rides are served as notices on their carrying message and
    # announced live, and a send's display marks are kept, served and refused before any
    # write.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_ride_is_a_notice_on_its_carrying_message",
    # The same notice lifecycle and unkeyed control on real OpenCode 2.
    "thalamus-harness-module runner::tests_opencode2_real::aft_notices::real_opencode2_aft_notice_replaces_waiting_reminders",
    "thalamus-harness-module runner::tests_opencode2_real::aft_notices::real_opencode2_aft_notice_without_key_delivers_waiting_reminders",
    "thalamus-harness-module runner::tests_opencode2_real::aft_notices::real_opencode2_aft_notice_expired_reminder_never_delivered",
    "thalamus-harness-module runner::tests_opencode2_real::aft_notices::real_opencode2_aft_notice_delivered_reminder_is_not_replaced",
    # A steer that reaches OpenCode after the next turn started belongs to that turn,
    # with the replies after it, when OpenCode's stored order proves it.
    "thalamus-harness-module runner::tests_opencode2_real::steer_before_start::late_steer::real_opencode2_a_late_steer_and_its_reply_belong_to_the_successor",
    "thalamus-harness-module runner::tests_opencode2_real::steer_before_start::late_steer::real_opencode2_answer_check_steer_follows_the_reply_that_did_not_see_it",
    # A waiting tool notice reserved for the run an owner's queued prompt starts goes to the
    # server after that prompt, so the turn starts on the prompt and the run is active.
    "thalamus-harness-module runner::tests_opencode2_real::steer_before_start::real_opencode2_run_started_behind_a_waiting_steer_is_active_while_its_turn_runs",
    # The same server with a stand-in for the Anthropic auth plugin: turn notes fall
    # through to a ride while the model takes none, and once it does, a note is listed
    # with the same anchor and text on every later request of the session.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_turn_notes_reach_the_auth_plugin_on_every_later_request",
    # The same server with a stand-in auth plugin and the stand-in model's provider listed
    # for cache_policy: a plan's cache reaches the plugin through cache() on every request
    # of its run, tool_wait() names a held plan tool call, and the plugin's touches move the
    # module's cache clock, a warm one counting as no step or spend.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_cache_policy_reaches_the_auth_plugin_and_its_touches_move_the_clock",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_billing_reports_match_their_stored_rows_in_the_payer_store",
    "thalamus-harness-module runner::tests_opencode2_real::payer_refusal_fallback::real_opencode2_records_payer_refusal_fallback",
    "thalamus-harness-module runner::tests_opencode2_real::payer_refusal_fallback::real_opencode2_records_payer_refusal_fallback_2_18_0",
    "thalamus-harness-module runner::tests_opencode2_real::payer_refusal_fallback::real_opencode2_content_refusal_keeps_the_security_subject",
    # A stand-in auth plugin asking routing for each request's account: a refused request
    # it sends anyway completes, or keeps the host's error when it fails; a limit it reports
    # for the run's admission ends the run as an account wait.
    "thalamus-harness-module runner::tests_opencode2_real::account_wait::real_opencode2_refused_request_sent_on_the_plugins_own_account_completes",
    "thalamus-harness-module runner::tests_opencode2_real::account_wait::real_opencode2_refused_request_that_then_fails_keeps_the_hosts_error",
    "thalamus-harness-module runner::tests_opencode2_real::account_wait::real_opencode2_run_ending_on_a_reported_limit_ends_as_an_account_wait",
    "thalamus-harness-module runner::tests_opencode2_real::account_wait::real_opencode2_plan_pause_keeps_the_next_start_behind_a_refused_retry",
    "thalamus-harness-module runner::tests_opencode2_real::account_wait::real_opencode2_plan_pause_resumes_the_request_after_a_tool",
    "thalamus-harness-module runner::tests_opencode2_real::account_wait::real_opencode2_a_refusal_told_to_the_plugin_sends_nothing_and_ends_as_an_account_wait",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_reports_host_retry_wait",
    "thalamus-harness-module runner::tests_opencode2_real::account_wait::real_opencode2_routing_capacity_wait_resumes_the_same_run_on_its_account",
    "thalamus-harness-module runner::tests_opencode2_real::account_wait::real_opencode2_routing_capacity_without_opt_in_still_ends_final",
    # With routing silent, a run that holds no account waits instead of sending on the
    # plugin's own login; a sign-in refusal ends the run for the person to sign in again.
    "thalamus-harness-module pi_hosted::tests::real::real_hosted_pi_head_auth_required_ends_the_run_for_a_sign_in",
    "thalamus-harness-module pi_hosted::tests::real::real_hosted_pi_head_routing_silence_holds_the_first_request_until_routing_answers",
    "thalamus-harness-module runner::tests_claude_code_real::real_claude_code_auth_required_ends_the_run_for_a_sign_in",
    "thalamus-harness-module runner::tests_claude_code_real::real_claude_code_routing_silence_holds_the_first_request_until_routing_answers",
    "thalamus-harness-module runner::tests_opencode2_real::account_wait::real_opencode2_a_plugin_that_throws_the_wait_end_text_ends_on_an_account_wait",
    "thalamus-harness-module runner::tests_opencode2_real::account_wait::real_opencode2_auth_required_ends_the_run_for_a_sign_in",
    "thalamus-harness-module runner::tests_opencode2_real::account_wait::real_opencode2_routing_silence_holds_the_first_request_until_routing_answers",
    # The same server started with the module's vault relay switched on and a stand-in vault
    # behind it: a stand-in auth plugin reads its share through the accessor the bridge
    # plugin installs, gets the vault's receipt field for field and not_found outside it.
    "thalamus-harness-module vault_relay::real_tests::real_opencode2_auth_plugin_reads_its_share_through_the_vault_relay",
    # With the relay on, the vault accessor plugin loads first: in the logins the module runs
    # before the server starts (a stand-in login method lists its share through it and is
    # recorded done), and in the server, where a stand-in auth plugin finds the accessor while
    # it loads and the Thalamus plugin installs no second one.
    "thalamus-harness-module vault_relay::real_tests::real_opencode2_a_login_reaches_the_vault_through_the_accessor_plugin",
    "thalamus-harness-module vault_relay::real_tests::real_opencode2_auth_plugins_find_the_vault_accessor_while_they_load",
    # The unattended logins of the published sign-in plugins, on the module's own server and
    # by OpenCode's `auth login`: both store the same.
    "thalamus-harness-module vault_relay::real_tests::logins::real_opencode2_logins_on_one_server_store_what_auth_login_stores",
    # The same turns on a relayed server with and without the vault accessor plugin send the
    # stand-in model the same requests: path, headers and body.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_the_vault_accessor_plugin_changes_no_model_request",
    # With the module away mid-run, the server's plugin holds the run's next model request
    # until a module instance has adopted the server again.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_model_request_waits_for_its_module_across_its_absence",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_marks_are_served_and_refused_before_any_write",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_sends_a_datetime_notice",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_view_dropping_a_ride_sends_its_result_without_it",
    "thalamus-harness-module runner::tests_opencode2_real::mid_run_rich_ui::real_opencode2_announces_the_stamp_changed_during_a_run",
    "thalamus-harness-module runner::tests_opencode2_real::model_change::real_opencode2_goes_on_with_the_earlier_model_when_the_picked_one_refuses",
    "thalamus-harness-module runner::tests_opencode2_real::model_change::real_opencode2_takes_a_picked_model_at_its_next_request",
    "thalamus-harness-module runner::tests_opencode2_real::model_change::real_opencode2_takes_another_effort_at_its_next_request",
    # The same server with the stand-in compaction provider: the session owner's sends
    # marked notice (core's inbox bundles), steered in, started on an idle session or
    # ridden on a tool result, reach session.entries as notices naming the owner.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_the_owners_notices_reach_compaction_as_notices",
    # Another agent's words relayed as a notice reach a compaction provider that declares
    # compaction-entry-speaks-for/v1 with the agent named on their entry.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_relayed_agent_notice_reaches_compaction_as_the_agents_words",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_display_rows_name_each_messages_sender",
    # Each module-sent message names its send's own key beside its sender on opted-in
    # reads and raw history, and an unkeyed send from a plan-named sender is refused.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_module_messages_name_their_send_ids",
    # A plan tool call's tag read answers the person's message its request showed under
    # that number, with the app's client_message_id, also after a cut took the message
    # out of later requests; a call made after the cut gets unknown_tag.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_tag_read_answers_a_person_message_through_a_cut",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_tag_read_of_a_native_synthetic_message_says_host_with_the_switch_on",
    # A moved message with several texts becomes several prompts in a row, which the
    # server's own chats never hold.
    "thalamus-harness-module runner::tests_opencode2_real::neighbouring_prompts::real_opencode2_a_chat_with_prompts_in_a_row_opens_and_takes_a_turn",
    # A switch that leaves the closed messages behind, there and back: the messages in use
    # reach both models, and an earlier cut brings covered ones back.
    "thalamus-harness-module runner::tests_opencode2_real::harness_move_border::real_harness_move_after_a_border_there_and_back",
    "thalamus-harness-module runner::tests_opencode2_real::harness_move_border::directions::real_switch_via_claude_and_pi",
    "thalamus-harness-module runner::tests_opencode2_real::harness_move_border::directions::real_switch_via_pi_and_antigravity",
    "thalamus-harness-module runner::tests_opencode2_real::harness_move_border::directions::real_switch_via_antigravity_and_claude",
    "thalamus-harness-module runner::tests_opencode2_real::harness_move_border::real_harness_move_after_a_border_between_two_prompts",
    "thalamus-harness-module runner::tests_opencode2_real::harness_move_border::real_harness_move_of_a_chat_that_only_its_view_makes_short_enough",
    "thalamus-harness-module runner::tests_opencode2_real::harness_move_border::real_harness_move_of_a_whole_chat_with_two_prompts_in_a_row",
    "thalamus-harness-module runner::tests_opencode2_real::harness_move_border::real_harness_move_after_a_border_from_claude_code",
    "thalamus-harness-module runner::tests_opencode2_real::harness_move_border::real_harness_move_after_a_border_to_antigravity",
    "thalamus-harness-module runner::tests_opencode2_real::harness_move_pi::real_harness_move_after_a_border_to_pi",
    "thalamus-harness-module runner::tests_opencode2_real::harness_move_border::packaged::real_harness_move_after_a_border_from_antigravity",
    "thalamus-harness-module runner::tests_opencode2_real::harness_move_border::packaged::real_harness_move_after_a_border_from_pi",
    "thalamus-harness-module runner::tests_opencode2_real::harness_move_border::packaged::real_harness_move_after_a_border_from_pi_stops_the_running_process",
    "thalamus-harness-module runner::tests_opencode2_real::harness_move_border::returned::real_harness_move_after_a_border_back_to_antigravity",
    # A chat switches harnesses before moving its sealed history to another data root.
    "thalamus-harness-module runner::tests_opencode2_real::harness_move_border::carried::real_sealed_carry_opencode_to_claude_code",
    "thalamus-harness-module runner::tests_opencode2_real::harness_move_border::carried::real_sealed_carry_opencode_to_antigravity",
    "thalamus-harness-module runner::tests_opencode2_real::harness_move::real_harness_move_opencode_to_claude_and_abort",
    "thalamus-harness-module runner::tests_opencode2_real::harness_move::real_app_harness_move_opencode_to_claude",
    "thalamus-harness-module runner::tests_opencode2_real::harness_move_agy::real_app_harness_move_opencode_to_antigravity",
    "thalamus-harness-module runner::tests_opencode2_real::harness_move::real_app_harness_move_claude_to_antigravity",
    "thalamus-harness-module runner::tests_opencode2_real::harness_move::real_app_harness_move_claude_to_opencode",
    "thalamus-harness-module runner::tests_opencode2_real::harness_move::real_harness_move_broca_from_claude",
    "thalamus-harness-module runner::tests_opencode2_real::harness_move::real_harness_move_broca_from_opencode",
    "thalamus-harness-module runner_tests::runner_harness_move_tests::app_flow::reply_method::real_reply_method_move_to_opencode",
    "thalamus-harness-module runner::tests_opencode2_real::host_rows::real_opencode2_continuation_host_rows_and_model_request_bytes",
    "thalamus-harness-module runner::tests_opencode2_real::host_rows::real_opencode2_output_limit_stores_a_coded_host_row_before_the_guard",
    "thalamus-harness-module runner::tests_claude_code_real::compaction::host_rows::real_claude_code_interrupt_compaction_facts_and_model_request_bytes",
    "thalamus-harness-module runner::tests_opencode2_real::retry_observations::real_opencode2_observes_retry_after_run_error_managed",
    "thalamus-harness-module runner::tests_opencode2_real::retry_observations::real_opencode2_observes_retry_after_run_error_unmanaged",
    "thalamus-harness-module runner::tests_opencode2_real::retry_observations::real_opencode2_observes_truncated_stream_managed_at_a_pending_bound",
    "thalamus-harness-module runner::tests_opencode2_real::retry_observations::real_opencode2_observes_truncated_stream_unmanaged_at_a_pending_bound",
    "thalamus-harness-module runner::tests_opencode2_real::retry_observations::real_opencode2_observes_server_restart_after_output_began",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_sends_an_upload_in_the_prompt_and_reads_it_back",
    # A stored photo reads back with media: "media_refs" as the descriptors media_ref, on
    # session.read and raw session.history, and its bytes by that ref's digest.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_stored_photo_reads_as_a_media_ref_whose_bytes_media_read_serves",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_reply_references_resolve_to_shown_outputs",
    # The same server: three turns, whose later requests go out joined from the last one.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_later_turns_request_goes_out_joined",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_turn_note_on_a_joined_request_is_not_appended_to_its_tool_result",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_request_after_a_tool_result_goes_out_without_asking",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_session_without_a_view_goes_out_without_asking_after_a_tool_result",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_send_rides_the_result_of_a_request_that_goes_out_without_asking",
    # The same server: a head of a thousand short messages under a view takes two tool
    # turns. Its recorded requests are the long session the plugin's tests replay.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_thousand_message_head_takes_tool_turns",
    # The same server: a compaction provider's read of entries before its view's window
    # (the message its cut names, a page from that message on, other named messages, or
    # the numbers the runner showed the model for parts of those messages) is answered
    # from those messages read one at a time, with the whole transcript's bytes.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_reads_before_the_window_answer_as_the_whole_transcript",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_worker_rows_wait_for_astrocyte_then_go",
    "thalamus-harness-module runner::tests_opencode2_real::worker_server::real_opencode2_worker_burst_keeps_head_exchanges_on_their_own_endpoint",
    "thalamus-harness-module runner::tests_opencode2_real::worker_server::real_opencode2_both_held_servers_finish_their_in_flight_turns_after_restart",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_session_retention_released_head_rows_wait_for_strict_watermark",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_session_retention_adopts_native_fixture_name",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_slow_server_is_kept",
    # The same server: one that exits is started again with no operation asking, and one
    # that answers no liveness probe for the (shortened) budget is kept and named degraded.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_an_exited_server_is_started_again_unasked",
    "thalamus-harness-module runner::tests_opencode2_real::abandoned_reply::omitted_parts::real_opencode2_recounts_after_an_unrun_tool",
    "thalamus-harness-module runner::tests_opencode2_real::abandoned_reply::cut_tool_stream::real_opencode2_omits_a_cut_tool_before_continuing_the_turn",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_hung_server_is_kept_and_named_degraded",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_replacing_a_hung_server_clears_its_liveness_complaint",
    # The same server under its holder: a start adopts it, or leaves it Unknown when its
    # holder doesn't answer; a stop ends only the server through its holder; and a launch
    # on a state tree whose server still runs is refused.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_start_adopts_the_held_server_and_starts_none_while_it_is_unknown",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_stop_ends_only_the_server_through_its_holder",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_launch_on_a_held_state_tree_is_refused",
    # A turn in flight when the module stops keeping its hosts finishes under its run id
    # after a start that opens the store again and adopts the server; runs end only from
    # the holder's evidence, each `interrupted` with its reason (holder_lost, keeper_lost,
    # host_exited, host_gone_at_start).
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_turn_in_flight_finishes_under_its_run_id_across_a_restart",
    # On the real OpenCode server, a changed launch holds new turns through replacement.
    # A busy turn completes on the old server unless it reaches the planned update bound.
    "thalamus-harness-module runner::tests_opencode2_real::host_update_calls::real_opencode2_a_host_update_hands_back_a_running_call",
    "thalamus-harness-module runner::tests_opencode2_real::host_update_calls::real_opencode2_a_host_update_tells_the_model_that_a_running_call_may_have_run",
    "thalamus-harness-module runner::tests_opencode2_real::host_update_drain::real_opencode2_launch_update_drains_before_replacing_the_server",
    "thalamus-harness-module runner::tests_opencode2_real::host_update_drain::real_opencode2_model_facts_path_change_waits_for_the_next_launch",
    "thalamus-harness-module runner::tests_opencode2_real::host_update_drain::real_opencode2_adopts_carried_server_with_older_model_facts",
    "thalamus-harness-module runner::tests_opencode2_real::host_update_drain::real_opencode2_a_withdrawn_catalog_stops_the_server_until_it_is_trusted_again",
    "thalamus-harness-module runner::tests_opencode2_real::live_models::real_opencode2_takes_a_new_model_while_it_runs",
    "thalamus-harness-module runner::tests_opencode2_real::live_models::real_opencode2_applies_a_changed_claude_limit_without_restarting",
    "thalamus-harness-module runner::tests_opencode2_real::live_models::real_opencode2_applies_opus_effort_on_both_a_key_and_a_subscription",
    "thalamus-harness-module runner::tests_opencode2_real::host_update_drain::real_opencode2_missing_relay_grant_drains_then_launches_with_a_fresh_grant",
    "thalamus-harness-module runner::tests_opencode2_real::host_update_drain::real_opencode2_launch_update_interrupts_only_at_the_drain_bound",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_runs_end_by_their_holders_evidence_with_its_reason",
    # A fork's question in flight when the module stops keeping its hosts carries on
    # after the next start, on the server its holder kept, and answers what its turn
    # came to rather than `model_error`.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_forks_question_in_flight_carries_on_across_a_restart",
    # A terminal stop whose seal ran out of time still stops the server. At the next
    # start, the runner uses the holder's `stopped` record to seal and resume the missed run.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_run_the_stops_seal_missed_resumes_at_the_next_start",
    # A drain `restart` that keeps the hosts, then the daemon's kill of the containment:
    # the next start ends the run `host_gone_at_start`.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_restart_drain_then_a_containment_kill_ends_the_run_host_gone_at_start",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_model_switch_starts_no_run",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_head_selection",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_restart_keeps_the_sessions_selected_model",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_foreign_agent_is_refused_then_replaced",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_stopped_module_starts_no_server_for_a_late_operation",
    # The same server: an undo is confirmed by reading the runner's newest message by id
    # before history is rewritten, and a reply's streamed text starts no driver pass while
    # every event type a turn publishes is one the driver lists.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_an_undo_is_confirmed_by_id_before_history_is_rewritten",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_an_undo_on_a_long_session_is_cut_in_place_and_the_next_turn_follows",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_streamed_text_starts_no_pass",
    # The same server: a session's window as the host keeps it is the window the server
    # lists, through turns, new views, an undo, a reconnected event stream and an
    # eviction, and a read of a kept window asks the server nothing.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_kept_windows_are_the_windows_the_server_lists",
    # The same server: a kept transcript outlives a reconnect only when the session's
    # durable log lists everything the stream missed, and a read after a message gone from
    # a long session stops at once.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_kept_transcript_outlives_a_reconnect_its_log_accounts_for",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_read_after_a_message_gone_from_a_long_session_stops_at_once",
    # The same server: a tool result's image stored with the record an earlier build wrote
    # (no media_ref, no media index row) gets its record from the media backfill after a
    # module restart, and its session's history version rises once.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_tool_result_image_stored_without_a_media_record_gets_one",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_tool_result_media_sizes_respect_the_session_boundary",
    # The same server: a fork's request in an empty child session of a head is the head's
    # last request byte for byte with the fork's messages after it (on the Anthropic route
    # one prompt-cache breakpoint moves to the fork's newest message), sent with the
    # head's prompt-cache identity headers (x-session-affinity and the session-id headers
    # OpenCode derives from the parent session), so it reaches the head's cache; the head
    # never sees it, and an undo makes its base unavailable. A
    # fork's tool call is refused and ends it, and a model failure answers model_error.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_fork_extends_the_heads_last_request_on_the_openai_route",
    "thalamus-harness-module runner::tests_opencode2_real::fork_effort::real_opencode2_fork_effort_handoff_lowers_the_question_variant",
    "thalamus-harness-module runner::tests_opencode2_real::head_effort::real_opencode2_head_effort_change_keeps_the_previous_request_as_prefix",
    "thalamus-harness-module runner::tests_opencode2_real::head_effort::real_opencode2_head_effort_change_below_a_marker_keeps_the_previous_request_as_prefix",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_fork_extends_the_heads_last_request_on_the_anthropic_route",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_fork_refuses_tool_calls_and_answers_model_failures",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_fork_extends_a_request_built_past_a_marker",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_fork_keeps_tool_results_on_both_sides_of_a_marker",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_fork_is_based_on_the_request_the_plugin_kept",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_fork_keeps_the_base_it_was_prepared_on_when_the_head_runs_on",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_fork_keeps_its_base_when_the_server_is_replaced",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_an_idle_head_is_forked_after_a_module_restart",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_an_idle_head_is_forked_after_the_server_is_replaced",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_head_past_a_marker_is_forked_after_the_server_is_replaced",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_rebuilds_a_fork_base_with_an_image_after_server_replacement",
    # The same server with a stand-in Astrocyte: a fork's child session is declared in the
    # billing roots file before its first model request, and deleted only once Astrocyte's
    # read watermark is past its done time plus the grace period.
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_fork_children_are_billed_before_they_go",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_fork_children_are_deleted_without_a_spending_tracker",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_fork_payer_rows_join_the_childs_stored_answers",
    # Opted-in forks need the real OpenCode model loop, a loopback model, and a stand-in
    # read-only provider (including a call held open through the ask deadline).
    "thalamus-harness-module runner::tests_opencode2_real::tools_tests::real_opencode2_fork_end_keeps_the_ask_waiting_on_its_tool",
    "thalamus-harness-module runner::tests_opencode2_real::tools_tests::real_opencode2_fork_tools_continuation_is_isolated_and_billed",
    "thalamus-harness-module runner::tests_opencode2_real::tools_tests::real_opencode2_fork_tools_eighth_request_is_final",
    "thalamus-harness-module runner::tests_opencode2_real::tools_tests::real_opencode2_fork_tools_timeout_keeps_the_completed_request",
    "thalamus-harness-module runner::tests_opencode2_real::tool_routes::real_opencode2_tool_routes_reach_the_model_and_readers",
    "thalamus-harness-module runner::tests_opencode2_real::real_opencode2_a_gone_or_undeletable_fork_child_is_settled",
    # THALAMUS_CLAUDE_CODE_BIN (supported Claude Code, staged by probes/claude-code-linux/
    # fetch.sh) and python3 (probes/claude-code-linux/standin.py as the model): the module
    # starts each session's headless Claude Code with a private HOME and config folder and
    # a placeholder key, runs a plan tool, takes a steer into a running turn, stops a turn,
    # resumes a session after a module restart, and serves the history Claude Code's
    # session file holds. No real account or quota.
    "thalamus-harness-module runner::tests_claude_code_real::real_claude_code_runs_a_plan_tool_and_serves_what_the_model_was_sent",
    "thalamus-harness-module runner::tests_claude_code_real::real_claude_code_deployment_turn_with_placed_and_bundled_plugins",
    "thalamus-harness-module runner::tests_claude_code_real::send_answers_early::real_claude_code_first_send_answers_pending_before_cold_start_then_runs_the_turn",
    "thalamus-harness-module runner::tests_claude_code_real::send_answers_early::real_claude_code_hold_wins_a_delayed_handover_then_wakes_one_turn",
    "thalamus-harness-module runner::tests_claude_code_real::spend_limit::real_claude_code_spend_limit_pauses_then_resumes_or_cancels",
    "thalamus-harness-module runner::tests_claude_code_real::plan_pause::real_claude_code_plan_pause_resumes_the_request_after_a_tool",
    "thalamus-harness-module runner::tests_claude_code_real::real_claude_code_plan_view_is_what_the_model_was_sent",
    "thalamus-harness-module runner::tests_claude_code_real::real_claude_code_takes_a_steer_into_the_running_turn",
    "thalamus-harness-module runner::tests_claude_code_real::parity::real_claude_code_pre_user_runs_on_first_and_later_sends",
    "thalamus-harness-module runner::tests_claude_code_real::parity::real_claude_code_send_ids_name_the_sender_key_on_opted_in_reads_and_raw_history",
    "thalamus-harness-module runner::tests_claude_code_real::parity::real_claude_code_call_yield_hands_back_a_waiting_mcp_call_for_a_persons_steer",
    "thalamus-harness-module runner::tests_claude_code_real::parity::real_claude_code_a_held_call_waits_for_its_late_answer",
    "thalamus-harness-module runner::tests_claude_code_real::parity::real_claude_code_a_message_lets_a_held_call_go",
    "thalamus-harness-module runner::tests_claude_code_real::limits::real_claude_code_a_sends_temperature_reaches_its_own_run_only",
    "thalamus-harness-module runner::tests_claude_code_real::parity::real_claude_code_notice_yield_hands_back_a_waiting_mcp_call_for_an_urgent_notice",
    "thalamus-harness-module runner::tests_claude_code_real::parity::real_claude_code_required_refresh_relaunches_only_its_session_without_rewriting_history",
    "thalamus-harness-module runner::tests_claude_code_real::real_claude_code_stops_a_running_turn",
    "thalamus-harness-module runner::tests_claude_code_real::real_claude_code_resumes_after_a_module_restart",
    "thalamus-harness-module runner::tests_claude_code_real::not_delivered::real_claude_code_no_stdin_twice_reads_not_delivered_and_never_writes_the_prompt",
    "thalamus-harness-module runner::tests_claude_code_real::refusal_fallback_probe::real_claude_code_refusal_fallback_probe",
    "thalamus-harness-module runner::tests_claude_code_real::refusal_fallback_probe::real_claude_code_content_refusal_at_the_end_of_a_turn_fails_the_run",
    # THALAMUS_PAYER_REFUSAL_SAMPLES names the output directory for an unedited Claude Code
    # transcript and the payer rows from its refusal and retry against a loopback model.
    "thalamus-harness-module runner::tests_claude_code_real::payer_refusal_sample::real_claude_code_records_refusal_and_retry_payer_sample",
    # Measurement probe: streamed dispatch order with and without readOnlyHint, and three
    # ways to end the next request, including raw journal/result/read evidence and --resume.
    "thalamus-harness-module runner::tests_claude_code_real::structured_output_probe::real_claude_code_structured_output_dispatch_and_turn_endings",
    "thalamus-harness-module runner::tests_claude_code_real::structured_output_probe::real_claude_code_empty_end_turn_completes",
    "thalamus-harness-module runner::tests_claude_code_real::structured_output_probe::real_claude_code_module_interrupt_does_not_report_host_exit",
    "thalamus-harness-module runner::tests_claude_code_real::structured_output::real_claude_code_structured_submit_ends_without_another_model_request",
    "thalamus-harness-module runner::tests_claude_code_real::structured_output::real_claude_code_structured_submit_takes_precedence_at_the_step_limit",
    "thalamus-harness-module runner::tests_claude_code_real::structured_output::real_claude_code_structured_submit_gates_plain_and_read_only_siblings",
    "thalamus-harness-module runner::tests_claude_code_real::structured_output::real_claude_code_provider_step_pair",
    "thalamus-harness-module runner::tests_claude_code_real::structured_output::real_claude_code_structured_submit_failed_absent_and_follow_up",
    "thalamus-harness-module runner::tests_claude_code_real::structured_output::real_claude_code_structured_final_text_uses_per_run_system_text",
    "thalamus-harness-module runner::tests_claude_code_real::structured_output::real_claude_code_without_structured_output_preserves_request_bytes",
    "thalamus-harness-module runner::tests_claude_code_real::structured_output::real_claude_code_structured_submit_recovers_from_the_journal",
    # Raw stream-json queue controls, with private loopback model and gated MCP tool.
    "thalamus-harness-module runner::tests_claude_code_real::queue_controls::real_claude_code_queue_later_and_capabilities",
    "thalamus-harness-module runner::tests_claude_code_real::queue_controls::real_claude_code_queue_cancel_pending_and_taken",
    "thalamus-harness-module runner::tests_claude_code_real::queue_controls::real_claude_code_queue_send_now_during_tool",
    "thalamus-harness-module runner::tests_claude_code_real::queue_controls::real_claude_code_queue_send_now_during_stream",
    "thalamus-harness-module runner::tests_claude_code_real::queue_controls::real_claude_code_queue_cancel_then_resend_steers",
    "thalamus-harness-module runner::tests_claude_code_real::queue_controls::real_claude_code_queue_restart_waiting",
    "thalamus-harness-module runner::tests_claude_code_real::host_unavailable::real_claude_code_host_unavailable_retires_before_a_delayed_start_and_never_writes",
    "thalamus-harness-module runner::tests_claude_code_real::host_unavailable::real_claude_code_host_unavailable_start_succeeding_at_minute_four_delivers",
    # The same rig: after a restart, the next --resume waits until the Claude Code launched
    # before it is proven gone, held with health Degraded past the barrier's bound.
    "thalamus-harness-module runner::tests_claude_code_real::real_claude_code_resume_waits_for_the_earlier_process_and_launches_once",
    # The same rig: a head started with harness.host_start stays idle with no Claude Code
    # until its first send, is adopted on its plan only (another plan is plan_drift), and
    # takes its first message from a plan-named sender as an ordered delivery list, read
    # back by a plan-named reader.
    "thalamus-harness-module runner::tests_claude_code_real::real_claude_code_head_starts_idle_and_takes_its_first_message_from_a_plan_sender",
    # The same notice lifecycle and unkeyed control on real Claude Code.
    "thalamus-harness-module runner::tests_claude_code_real::aft_notices::real_claude_code_aft_notice_replaces_waiting_reminders",
    "thalamus-harness-module runner::tests_claude_code_real::aft_notices::real_claude_code_aft_notice_without_key_delivers_waiting_reminders",
    "thalamus-harness-module runner::tests_claude_code_real::aft_notices::real_claude_code_aft_notice_expired_reminder_never_delivered",
    "thalamus-harness-module runner::tests_claude_code_real::aft_notices::real_claude_code_aft_notice_delivered_reminder_is_not_replaced",
    # A steer at a run's last model request: the extra pass Claude Code runs for it
    # belongs to the run; a steer during a tool call joins after the tool's result.
    "thalamus-harness-module runner::tests_claude_code_real::turn_end_steers::real_claude_code_list_steer_at_the_last_request_runs_its_pass_in_the_run",
    "thalamus-harness-module runner::tests_claude_code_real::turn_end_steers::real_claude_code_plain_steer_at_the_last_request_runs_its_pass_in_the_run",
    "thalamus-harness-module runner::tests_claude_code_real::turn_end_steers::real_claude_code_steer_at_the_last_request_waits_for_no_run_start",
    "thalamus-harness-module runner::tests_claude_code_real::turn_end_steers::real_claude_code_steer_during_a_tool_call_joins_after_its_result",
    # "Send now" (`session.promote`): a queued message promoted while a tool runs joins
    # the turn after the tool's result, never inside it.
    "thalamus-harness-module runner::tests_claude_code_real::turn_end_steers::real_claude_code_promoted_send_joins_after_the_running_tools_result",
    "thalamus-harness-module runner::tests_claude_code_real::turn_end_steers::real_claude_code_legacy_queue_promoted_send_joins_the_turn",
    "thalamus-harness-module runner::tests_claude_code_real::turn_end_steers::real_claude_code_legacy_queue_waits_for_its_own_turn",
    # A run stopped before Claude Code took its steer in ends at once and the steer's turn
    # is a run of its own; one stopped after the intake keeps the steer.
    "thalamus-harness-module runner::tests_claude_code_real::turn_end_steers::real_claude_code_stop_before_a_steer_is_taken_in_starts_a_run_for_it",
    "thalamus-harness-module runner::tests_claude_code_real::turn_end_steers::real_claude_code_stop_after_a_steer_is_taken_in_keeps_it_in_the_run",
    # Messages Claude Code held queued and takes into one turn together land on its one
    # row: two steers at a stop, a steer with an interrupting send, two at a turn's end.
    "thalamus-harness-module runner::tests_claude_code_real::turn_end_steers::real_claude_code_two_steers_waiting_at_a_stop_are_one_new_run",
    "thalamus-harness-module runner::tests_claude_code_real::turn_end_steers::real_claude_code_an_interrupting_send_takes_the_waiting_steer_into_its_run",
    "thalamus-harness-module runner::tests_claude_code_real::turn_end_steers::real_claude_code_two_steers_waiting_at_a_turns_end_land_on_their_one_row",
    "thalamus-harness-module runner::tests_claude_code_real::real_claude_code_start_refused_after_launch_leaves_no_session",
    "thalamus-harness-module runner::tests_claude_code_real::real_claude_code_head_refuses_another_plan_as_plan_drift",
    # The same rig with the module's gateway between Claude Code and an in-process stand-in
    # model, a stand-in vault and a stand-in router, as a module start wires them: a run's
    # first model request goes out on the account routing chose for that run, and a turn
    # ending on the provider's refusal ends with the error class the llm-runner contract
    # gives it (a 429 is `transient`, with its wait), and the rate limit is reported to
    # routing for the account it chose.
    "thalamus-harness-module runner::tests_claude_code_real::real_claude_code_runs_first_request_goes_out_on_the_account_routing_chose",
    "thalamus-harness-module runner::tests_claude_code_real::real_claude_code_turns_ending_on_a_provider_refusal_carry_its_class",
    "thalamus-harness-module runner::tests_claude_code_real::real_claude_code_provider_400_keeps_only_the_needed_sends",
    "thalamus-harness-module runner::tests_claude_code_real::real_claude_code_reports_host_retry_wait",
    "thalamus-harness-module runner::tests_claude_code_real::real_claude_code_gateway_backs_off_an_upstream_502_but_not_a_refused_connect",
    # The same gateway rig with routing refusing the account, or unreachable: the gateway
    # forwards nothing and each run ends with routing's answer as its error.
    "thalamus-harness-module runner::tests_claude_code_real::account_wait::real_claude_code_runs_refused_an_account_end_with_routings_answer",
    "thalamus-harness-module runner::tests_claude_code_real::account_wait::real_claude_code_run_with_routing_unreachable_waits_until_cancelled",
    "thalamus-harness-module runner::tests_claude_code_real::account_wait::real_claude_code_waits_for_an_account_before_and_in_the_middle_of_a_turn",
    "thalamus-harness-module runner::tests_claude_code_real::account_wait::real_claude_code_a_stop_ends_the_wait_for_an_account_at_once",
    "thalamus-harness-module runner::tests_claude_code_real::parity::real_claude_code_a_waiting_message_never_cuts_the_run_before_it",
    # The same gateway rig: after a turn that ended on the provider's 429, which Claude Code
    # drops, the history keeps every message of each later turn's request (one Claude Code
    # sends again under an id the runner numbered before the drop included), and the
    # history version rises only for the dropped turn.
    "thalamus-harness-module runner::tests_claude_code_real::real_claude_code_keeps_every_turn_after_one_it_dropped",
    # The first rig: each of a turn's steps reports its model and usage, from the response
    # Claude Code recorded with the step's answer, in session usage and the run's usage.
    "thalamus-harness-module runner::tests_claude_code_real::real_claude_code_reports_each_steps_model_and_usage",
    "thalamus-harness-module runner::tests_claude_code_real::real_claude_code_lists_a_runs_tool_calls_with_their_keys_and_pins",
    "thalamus-harness-module runner::tests_claude_code_real::tool_versions::real_claude_code_tool_versions",
    # The first rig: a session's roots.json entry for Astrocyte (active, its exact config
    # folder, its owner) was written before the stand-in model received any request.
    "thalamus-harness-module runner::tests_claude_code_real::real_claude_code_declares_its_session_to_astrocyte_before_its_first_request",
    "thalamus-harness-module runner::tests_claude_code_real::real_claude_code_model_switch_records_rewritten_rows_and_blobs",
    "thalamus-harness-module runner::tests_claude_code_real::real_claude_code_text_only_thinking_rewrite_keeps_provider_identity_once",
    "thalamus-harness-module runner::tests_claude_code_real::real_claude_code_a_tool_change_strips_earlier_signed_reasoning",
    "thalamus-harness-module runner::tests_claude_code_real::real_claude_code_retry_usage_is_counted_once_and_survives_restart",
    # The first rig: a session stored with content-hash answer ids moves to provider
    # message ids in one write at the next start; that write interrupted after each step
    # changes no read, and the one that finishes raises the history version once and
    # counts no spend again.
    "thalamus-harness-module runner::tests_claude_code_real::real_claude_code_pre_deploy_history_moves_to_provider_ids_in_one_write",
    # A long mutating plan tool call is recorded under its key before its provider sees
    # it, and run.cancel and an interrupting send stop the call while it runs. A module
    # restart leaves an in-flight call's outcome unknown, even if the tool is pure.
    "thalamus-harness-module runner::tests_claude_code_real::real_claude_code_cancel_and_an_interrupt_stop_a_long_mutating_call",
    "thalamus-harness-module runner::tests_claude_code_real::real_claude_code_restart_leaves_an_in_flight_pure_call_unknown",
    # Two responses making one tool_use id: 2.1.318 runs the call once and asks for it once.
    "thalamus-harness-module runner::tests_claude_code_real::real_claude_code_runs_a_tool_use_id_two_responses_made_once",
    # A prompt or steer starting with `/` reaches the model and every read exactly as sent,
    # never as one of Claude Code's own commands: the host marks it, the gateway and the
    # session-file reader take the mark off.
    "thalamus-harness-module runner::tests_claude_code_real::groups::real_claude_code_takes_a_slash_send_as_plain_user_text",
    "thalamus-harness-module runner::tests_claude_code_real::real_claude_code_gateway_writes_a_payer_row_per_forwarded_request",
    "thalamus-harness-module runner::tests_claude_code_real::real_claude_code_gateway_without_a_request_id_names_its_message_id",
    # The send-side groups a Claude Code session serves from the shared runner, each
    # against the conformance kit's cases: marks and client message ids, wake directives,
    # the rich UI stamp, user commands, sender succession, a granted interrupt, the
    # shutdown reason, and retract before and after the hand-over to Claude Code.
    "thalamus-harness-module runner::tests_claude_code_real::groups::real_claude_code_serves_a_sends_marks_and_client_id_on_the_message_it_landed_as",
    "thalamus-harness-module runner::tests_claude_code_real::groups::real_claude_code_sends_a_datetime_notice",
    "thalamus-harness-module runner::tests_claude_code_real::groups::real_claude_code_reports_the_wake_directive_its_final_reply_ends_with",
    "thalamus-harness-module runner::tests_claude_code_real::groups::real_claude_code_serves_the_plans_rich_ui_stamp_on_its_runs_replies",
    "thalamus-harness-module runner::tests_claude_code_real::groups::real_claude_code_relays_user_commands_to_their_provider_and_never_to_claude_code",
    "thalamus-harness-module runner::tests_claude_code_real::groups::real_claude_code_a_successor_sender_retries_and_reads_its_predecessors_send",
    "thalamus-harness-module runner::tests_claude_code_real::groups::real_claude_code_a_granted_interrupt_cancels_the_running_turn_for_its_message",
    "thalamus-harness-module runner::tests_claude_code_real::groups::real_claude_code_a_run_a_module_shutdown_cut_records_why",
    "thalamus-harness-module runner::tests_claude_code_real::groups::real_claude_code_retract_withdraws_only_a_send_not_yet_handed_over",
    # Live events on session.subscribe: a tool turn followed as it happens, a run its
    # Claude Code process's death ended, a module sender named on its message, a response
    # cut mid-stream and followed by another request, a running call's start reaching
    # subscribers (and a mid-call attach) while it runs, and the order Claude Code runs a
    # call and writes its answer in, which publishing the running call's start rests on.
    "thalamus-harness-module runner::tests_claude_code_real::live::real_claude_code_a_subscriber_follows_a_tool_turn_as_it_happens",
    # A failed tool's live finish and run history use the tool's error flag, and the live size
    # is the text Claude Code saved, also when Claude Code shortens a long error itself.
    "thalamus-harness-module runner::tests_claude_code_real::live::real_claude_code_tool_finishes_use_saved_errors_and_sizes",
    # Real Claude Code and its gateway: record tool input while it streams and on mid-call attach.
    "thalamus-harness-module runner::tests_claude_code_real::tool_input_delta::real_claude_code_records_tool_input_delta",
    "thalamus-harness-module runner::tests_claude_code_real::say_live::real_claude_code_say_live_and_read",
    "thalamus-harness-module runner::tests_claude_code_real::say_live::real_claude_code_answer_check_aborts_the_native_retry_before_ending",
    "thalamus-harness-module runner::tests_claude_code_real::say_live::real_claude_code_answer_check_prompts_say_in_the_same_run",
    # Real Claude Code and a slow loopback model: an ordered subscriber gets each piece of a
    # reply as soon as a plain one does.
    "thalamus-harness-module runner::tests_claude_code_real::ordered_pace::real_claude_code_the_ordered_feed_keeps_the_plain_feeds_pace",
    "thalamus-harness-module runner::tests_claude_code_real::read_tool::real_claude_code_read_tool_session_read",
    # The same real host publishes a hint per model step, including a provider refusal.
    "thalamus-harness-module runner::tests_claude_code_real::live::real_claude_code_a_two_step_turn_publishes_a_step_hint_per_step",
    "thalamus-harness-module runner::tests_claude_code_real::live::real_claude_code_turn_ended_run_references_match_session_read",
    "thalamus-harness-module runner::tests_claude_code_real::live::real_claude_code_a_failed_step_publishes_a_failed_hint",
    "thalamus-harness-module runner::tests_claude_code_real::live::real_claude_code_a_process_exit_ends_its_run_once_after_its_rows",
    "thalamus-harness-module runner::tests_claude_code_real::live::real_claude_code_resumes_a_cut_first_step_under_the_same_run",
    "thalamus-harness-module runner::tests_claude_code_real::model_change::real_claude_code_goes_on_with_the_earlier_model_when_the_picked_one_refuses",
    "thalamus-harness-module runner::tests_claude_code_real::model_change::real_claude_code_takes_a_picked_model_at_its_next_request",
    "thalamus-harness-module runner::tests_claude_code_real::model_change::real_claude_code_switches_before_the_first_request_can_go_out",
    "thalamus-harness-module runner::tests_claude_code_real::model_change::real_claude_code_takes_another_effort_at_its_next_request",
    "thalamus-harness-module runner::tests_claude_code_real::live::real_claude_code_resumes_a_cut_step_under_the_same_run",
    "thalamus-harness-module runner::tests_claude_code_real::live::real_claude_code_resumes_a_cut_step_with_a_compaction_provider",
    "thalamus-harness-module runner::tests_claude_code_real::mid_run_apply::real_claude_code_applies_a_plan_mid_run_at_a_history_cut",
    "thalamus-harness-module runner::tests_claude_code_real::mid_run_apply::real_claude_code_leaves_a_plan_pending_after_an_inside_run_edit",
    "thalamus-harness-module runner::tests_claude_code_real::mid_run_apply::real_claude_code_resumes_the_same_request_after_a_mid_run_plan_write",
    "thalamus-harness-module runner::tests_claude_code_real::mid_run_apply::real_claude_code_resumes_the_same_compacted_request_without_a_plan_change",
    "thalamus-harness-module runner::tests_claude_code_real::live::real_claude_code_a_senders_message_names_it_when_it_starts",
    "thalamus-harness-module runner::tests_claude_code_real::live::real_claude_code_a_cut_and_retried_response_leaves_only_the_stored_answer",
    "thalamus-harness-module runner::tests_claude_code_real::live::real_claude_code_stopped_usage_keeps_reported_input_and_estimates_output",
    "thalamus-harness-module runner::tests_claude_code_real::live::real_claude_code_a_running_calls_start_reaches_subscribers_while_it_runs",
    "thalamus-harness-module runner::tests_claude_code_real::live::real_claude_code_writes_an_answer_after_running_its_call_and_before_it_returns",
    # Requests rendered from the plan: the plan-text block a launch and a resume send, where
    # Claude Code's control message stands, a plan note joined to it, a change applied at
    # its reconcile point (across a restart and a --resume relaunch), a request without
    # its plan text held, and the first run after the deploy sent as before.
    "thalamus-harness-module runner::tests_claude_code_real::rendering::real_claude_code_sends_its_launch_system_text_as_exactly_one_system_block",
    "thalamus-harness-module runner::tests_claude_code_real::rendering::real_claude_code_reads_and_resumes_a_deep_project_journal",
    "thalamus-harness-module runner::tests_claude_code_real::rendering::real_claude_code_records_where_its_control_message_stands",
    "thalamus-harness-module runner::tests_claude_code_real::effort_cache::real_claude_code_records_its_requests_across_effort_changes",
    "thalamus-harness-module runner::tests_claude_code_real::compaction::real_claude_code_compacted_effort_change_runs_at_the_new_effort",
    "thalamus-harness-module runner::tests_claude_code_real::cache_ttl::real_claude_code_long_cache_makes_every_marker_an_hour",
    "thalamus-harness-module runner::tests_claude_code_real::effort_cache::real_claude_code_pins_the_request_level_effort_on_a_cache_keeping_model",
    "thalamus-harness-module runner::tests_claude_code_real::rendering::real_claude_code_joins_a_plan_note_to_its_control_message",
    "thalamus-harness-module runner::tests_claude_code_real::rendering::real_claude_code_applies_system_text_and_tools_together_at_the_reconcile_point",
    "thalamus-harness-module runner::tests_claude_code_real::rendering::real_claude_code_holds_a_request_without_its_plan_text",
    "thalamus-harness-module runner::tests_claude_code_real::rendering::real_claude_code_renders_the_first_run_after_the_deploy_as_before",
    "thalamus-harness-module runner::tests_claude_code_real::rendering::real_claude_code_resumes_with_its_first_launchs_system_text",
    # Run limits the module holds for Claude Code: a step limit ends a tool chain
    # `max_steps` with the last step's call unrun and no request after it (one request
    # retried after a 429), a text answer within the limit completes its run, an output
    # cap is every request's max_tokens (with a provider's default plan text, across a
    # restart), and a `tools: []` session is offered no tool (across a restart).
    "thalamus-harness-module runner::tests_claude_code_real::limits::real_claude_code_ends_a_run_at_its_step_limit",
    "thalamus-harness-module runner::tests_claude_code_real::limits::real_claude_code_cut_call_continues_and_three_cut_steps_end_run",
    "thalamus-harness-module runner::tests_claude_code_real::restart_waits::real_claude_code_a_restart_waits_for_the_running_step",
    "thalamus-harness-module runner::tests_claude_code_real::limits::real_claude_code_completes_a_run_that_answers_within_its_step_limit",
    "thalamus-harness-module runner::tests_claude_code_real::limits::real_claude_code_caps_each_request_at_the_sessions_output_cap",
    "thalamus-harness-module runner::tests_claude_code_real::limits::real_claude_code_offers_a_no_tools_session_no_tool",
    # A tool-free summarizer-shaped Claude Code child: long text, then reconciliation,
    # with no added instructions beyond the fixed billing and SDK system blocks.
    "thalamus-harness-module runner::tests_claude_code_real::child::real_claude_code_tool_free_child_answers_two_plain_turns_with_a_long_reply",
    # Stopping everything a Claude Code session runs: a long mutating call stopped by its
    # key and the turn's end told once and last; a held call's result that comes after the
    # run's end settles its record, publishes nothing, and is what reads list.
    "thalamus-harness-module runner::tests_claude_code_real::stop_all::real_claude_code_stop_all_stops_a_long_mutating_call_and_ends_the_turn_once",
    "thalamus-harness-module runner::tests_claude_code_real::stop_all::real_claude_code_a_result_after_stop_alls_run_end_settles_the_record_and_publishes_nothing",
    "thalamus-harness-module runner::tests_claude_code_real::host_parts::real_claude_code_marks_interrupt_parts_and_rewrites_history_in_place_during_a_resumed_tool_turn_without_kept_body_reads",
    # Photos and files on Claude Code: a send's uploads reach the model as stdin image
    # and document blocks with their bytes (an unsupported type refused before sending),
    # a send of files alone lands where Claude Code first sent it, media bytes are read
    # from Claude Code's session file after a restart and refused like the session's text
    # once the file is gone, and a steered photo reaches the running turn. Claude Code's
    # note naming its saved copy of a photo leaves the requests and reads of a session this
    # build created, and stays, byte for byte, on one an earlier build created.
    "thalamus-harness-module runner::tests_claude_code_real::media::real_claude_code_sends_photos_and_a_document_as_stdin_blocks_with_their_bytes",
    "thalamus-harness-module runner::tests_claude_code_real::media::real_claude_code_lands_a_send_of_files_alone",
    "thalamus-harness-module runner::tests_claude_code_real::media::real_claude_code_reads_media_from_the_session_file_and_refuses_it_once_the_file_is_gone",
    "thalamus-harness-module runner::tests_claude_code_real::media::real_claude_code_takes_a_steered_photo_into_the_running_turn",
    "thalamus-harness-module runner::tests_claude_code_real::media::real_claude_code_image_notes_leave_only_new_sessions",
    # Retention on Claude Code: an expired session's reads answer expired at once, while
    # its folder and session file stay until Astrocyte's acknowledgement lists it and an
    # hour has passed since it became done, across module restarts, the acknowledgement
    # arriving while the module is down.
    "thalamus-harness-module runner::tests_claude_code_real::retention::real_claude_code_keeps_an_expired_sessions_file_until_astrocyte_has_read_it",
    # Sends delivered with a tool result: a ride and a turn note after their result, a
    # note on a model with no note form taking its list's next mode (and a system-text
    # change applied at the run's start there), and notes riding their results after a
    # switch to such a model.
    "thalamus-harness-module runner::tests_claude_code_real::notices::real_claude_code_a_ride_and_a_turn_note_reach_the_model_with_their_result",
    "thalamus-harness-module runner::tests_claude_code_real::notices::real_claude_code_a_rides_receipt_names_the_message_that_holds_the_result",
    "thalamus-harness-module runner::tests_claude_code_real::notices::real_claude_code_on_a_model_without_a_note_form_a_note_rides_and_a_change_waits",
    "thalamus-harness-module runner::tests_claude_code_real::notices::real_claude_code_after_a_switch_to_a_model_without_a_note_form_notes_ride_their_results",
    # Plan changes to the tools: an added tool taken through list_changed with no restart;
    # a removed tool refused at the MCP gate and a relaunch when the process isn't told;
    # a required change that can't be installed; the run's first request checked against
    # the change; a route change going ahead with a required tools change pending.
    "thalamus-harness-module runner::tests_claude_code_real::tools::real_claude_code_takes_an_added_tool_without_a_relaunch",
    "thalamus-harness-module runner::tests_claude_code_real::tools::real_claude_code_removes_then_adds_a_tool_without_relaunch_and_resumes_with_same_tools",
    "thalamus-harness-module runner::tests_claude_code_real::tools::real_claude_code_queued_addition_after_process_exit",
    "thalamus-harness-module runner::tests_claude_code_real::tools::real_claude_code_queued_addition_on_running_process",
    "thalamus-harness-module runner::tests_claude_code_real::tools::real_claude_code_tool_routes_reach_the_model",
    "thalamus-harness-module runner::tests_claude_code_real::tools::real_claude_code_tool_result_sends_only_model_facing_content",
    "thalamus-harness-module runner::tests_claude_code_real::tools::real_claude_code_program_only_data_never_reaches_the_model",
    "thalamus-harness-module runner::tests_claude_code_real::tools::real_claude_code_runs_a_tool_with_a_dot_in_its_name",
    "thalamus-harness-module runner::tests_claude_code_real::tools::real_claude_code_applies_changed_tool_definitions_at_the_next_run",
    "thalamus-harness-module runner::tests_claude_code_real::tools::real_claude_code_applies_changed_tool_definitions_and_added_compaction_at_the_next_run",
    "thalamus-harness-module runner::tests_claude_code_real::tools::real_claude_code_applies_changed_tool_definitions_and_added_tool_without_a_relaunch",
    "thalamus-harness-module runner::tests_claude_code_real::tools::real_claude_code_passes_inputs_its_restored_tool_schema_does_not_allow",
    "thalamus-harness-module runner::tests_claude_code_real::tools::real_claude_code_refuses_a_removed_tool_and_relaunches_when_not_told",
    "thalamus-harness-module runner::tests_claude_code_real::tools::real_claude_code_ends_a_run_when_a_required_tools_change_cant_be_installed",
    "thalamus-harness-module runner::tests_claude_code_real::tools::real_claude_code_checks_a_runs_first_request_against_the_tools_change",
    "thalamus-harness-module runner::tests_claude_code_real::tools::real_claude_code_applies_a_change_keeping_tool_names_at_its_reconcile_point",
    "thalamus-harness-module runner::tests_claude_code_real::tools::real_claude_code_goes_ahead_on_a_route_change_with_a_tools_change_pending",
    # The conformance kit's Claude Code defects: Claude Code's own ask for visible output
    # read as host text, each sender's send starting a row named for it, a run cut at its
    # output cap ending there, Claude Code's context guard ending a run as
    # context_overflow, a reused tool_use id refused unrun, reasoning tokens reported only
    # when the provider did, and a plan with no system text running.
    "thalamus-harness-module runner::tests_claude_code_real::host_parts::real_claude_code_marks_its_ask_for_visible_output_as_host_text",
    "thalamus-harness-module runner::tests_claude_code_real::live::real_claude_code_each_senders_send_starts_a_row_naming_it",
    "thalamus-harness-module runner::tests_claude_code_real::steer_samples::real_claude_code_records_steer_frame_samples",
    "thalamus-harness-module runner::tests_claude_code_real::mid_turn::real_claude_code_mid_turn_carrier_on_rollback",
    "thalamus-harness-module runner::tests_claude_code_real::mid_turn::upgrade::real_claude_code_upgrade_from_2_1_332_keeps_request_bytes_except_billing_stamp",
    "thalamus-harness-module runner::tests_claude_code_real::mid_turn::upgrade::real_claude_code_upgrade_and_rollback_keep_cached_prefix_bytes",
    "thalamus-harness-module runner::tests_claude_code_real::mid_turn_samples::real_claude_code_records_merged_mid_turn_reader_bodies",
    "thalamus-harness-module runner::tests_claude_code_real::real_claude_code_ends_a_run_cut_at_its_output_cap_without_going_on",
    "thalamus-harness-module runner::tests_claude_code_real::real_claude_code_ends_a_run_its_context_guard_refuses_as_context_overflow",
    "thalamus-harness-module runner::tests_claude_code_real::real_claude_code_refuses_a_tool_use_id_a_later_step_uses_again",
    "thalamus-harness-module runner::tests_claude_code_real::real_claude_code_tool_repetition_guidance_reaches_the_model",
    "thalamus-harness-module runner::tests_claude_code_real::real_claude_code_reports_reasoning_tokens_only_when_the_provider_did",
    "thalamus-harness-module runner::tests_claude_code_real::real_claude_code_runs_a_plan_with_no_system_text",
    # Each run's model and effort (head selection): set by the mod's turn.step hook from
    # what the module writes before the run's prompt, a request without them held at the
    # gateway, selections Claude Code can't run refused, and a plan's model taking effect
    # at the next run's start.
    "thalamus-harness-module runner::tests_claude_code_real::selection::real_claude_code_runs_each_run_on_the_model_and_effort_it_selected",
    "thalamus-harness-module runner::tests_claude_code_real::selection::real_claude_code_preserves_medium_on_both_56_models",
    "thalamus-harness-module runner::tests_claude_code_real::selection::real_claude_code_holds_a_request_that_doesnt_carry_its_runs_selection",
    "thalamus-harness-module runner::tests_claude_code_real::selection::real_claude_code_refuses_a_selection_it_cant_run",
    "thalamus-harness-module runner::tests_claude_code_real::selection::real_claude_code_applies_a_plan_model_change_at_the_next_run_start",
    # The gateway rig, and the first rig for the legacy-id upgrade: records the sample set
    # runner-pages-claude-code-v1 (the reads, display histories, heads and live frames of
    # thirteen cases) into THALAMUS_RECORD_DIR when that is set, refusing to write one that
    # holds an email address or a machine's home or temporary folder.
    "thalamus-harness-module runner::tests_claude_code_real::pages::real_claude_code_records_the_pages_apps_read",
    # Claude Code's own limit for failed results (llm-runner §11.3.1): with the runner's
    # cut on, a failed result and a refusal reach the model whole within 11,024 UTF-16
    # units with the runner's note; with it off, Claude Code still shortens a failed
    # result one unit past that limit.
    "thalamus-harness-module runner::tests_claude_code_real::error_limit::real_claude_code_reads_a_failed_result_cut_to_its_own_limit_whole",
    "thalamus-harness-module runner::tests_claude_code_real::error_limit::real_claude_code_saves_the_cut_result_it_sends_and_keeps_it_after_a_restart",
    "thalamus-harness-module runner::tests_claude_code_real::error_limit::real_claude_code_still_shortens_a_failed_result_one_unit_past_its_limit",
    "thalamus-harness-module runner::tests_claude_code_real::error_limit::real_claude_code_reads_a_refusal_cut_to_its_own_limit_whole",
    "thalamus-harness-module runner::tests_claude_code_real::error_limit::real_claude_code_reads_a_refusal_no_cut_fits_as_the_fixed_text",
    # Record the reader sample sets thalamus-read-cut-v2 and thalamus-display-cut-v2 into
    # THALAMUS_TOOL_RESULT_ERROR_SAMPLES when that is set, with the runner's cut off and on.
    "thalamus-harness-module runner::tests_opencode2_real::tool_routes::real_opencode2_records_the_cut_sample_sets",
    "thalamus-harness-module pi_hosted::tests::real::on_demand_restart::real_pi_records_the_cut_sample_sets",
    "thalamus-harness-module antigravity::host::tests_real::real_antigravity_records_the_cut_sample_sets",
    # Compaction on Claude Code: the host's table of model limits held to Claude Code
    # 2.1.318's own window (as its get_context_usage control request reports it) and the
    # max_tokens its request journal records; and the runner's marker written through
    # /compact, counted written, with the history numbered on across it after a module
    # restart and --resume; every request rendered from the view by the gateway across the
    # marker and the resume, refusals included; and a session without a compaction provider
    # forwarded byte for byte as the capture taken before the gateway rendered views; and a
    # session whose replies echo tag numbers, served cleaned, reading its unchanged file
    # again (at each step and at a module start) without cutting or storing anything again.
    "thalamus-harness-module runner::tests_claude_code_real::compaction::real_claude_code_reports_the_model_limits_the_host_lists",
    "thalamus-harness-module runner::tests_claude_code_real::compaction::real_claude_code_writes_the_runners_marker_and_numbers_on_across_it",
    "thalamus-harness-module runner::tests_claude_code_real::compaction::real_claude_code_renders_each_request_from_its_view_across_a_marker_and_a_resume",
    "thalamus-harness-module runner::tests_claude_code_real::compaction::real_claude_code_tool_result_view_replaces_output_only",
    "thalamus-harness-module runner::tests_claude_code_real::compaction::real_claude_code_tool_result_view_replaces_output_and_keeps_one_attachment",
    "thalamus-harness-module runner::tests_claude_code_real::compaction::real_claude_code_without_a_compaction_provider_forwards_as_before",
    "thalamus-harness-module runner::tests_claude_code_real::compaction::real_claude_code_reads_its_unchanged_file_again_without_a_rewrite",
    # The same rig with --features test-support, run by hand: THALAMUS_CC_LIVE=1 sends one
    # short session to Anthropic (claude-haiku-5-5) on Claude Code's own sign-in, through
    # the gateway's pass-through mode, with a compaction view handed over mid tool loop;
    # THALAMUS_TEST_CLAUDE_CODE_UPSTREAM=standin sends it to the stand-in model instead.
    # Without either it refuses to run.
    "thalamus-harness-module runner::tests_claude_code_real::compaction_live::real_claude_code_renders_a_view_mid_tool_loop_on_a_live_model",
    "thalamus-harness-module runner::tests_claude_code_real::stopped_reply::real_claude_code_leaves_a_stopped_answer_out_of_the_chat",
    "thalamus-harness-module runner::tests_claude_code_real::stopped_reply::real_claude_code_shows_nothing_of_its_own_right_after_a_stop",
    "thalamus-harness-module antigravity::host::tests_real::stopped_reply::real_antigravity_a_stopped_reply_is_neither_shown_nor_sent",
    "thalamus-harness-module antigravity::host::tests_real::stopped_reply::real_antigravity_a_stopped_reply_found_after_a_restart_is_left_out",
    "thalamus-harness-module antigravity::host::tests_real::stopped_reply::real_antigravity_a_stopped_reply_stored_before_the_rule_stays_as_it_was",
    "thalamus-harness-module pi_hosted::tests::real::stopped_reply::real_pi_a_stopped_reply_is_neither_shown_nor_sent",
    "thalamus-harness-module pi_hosted::tests::real::stopped_reply::real_pi_a_stopped_reply_stored_before_the_rule_stays_as_it_was",
    "thalamus-harness-module runner::tests_opencode2_real::stopped_reply::real_opencode2_a_stopped_reply_is_neither_shown_nor_sent",
    "thalamus-harness-module runner::tests_opencode2_real::stopped_reply::real_opencode2_a_stopped_reply_whose_tool_ran_stays",
    "thalamus-harness-module runner::tests_opencode2_real::stopped_reply::real_opencode2_an_interrupting_message_goes_out_without_the_stopped_reply",
    "thalamus-harness-module runner::tests_opencode2_real::stopped_reply::real_opencode2_a_stopped_reply_its_server_never_finished_is_left_out",
    "thalamus-harness-module runner::tests_opencode2_real::stopped_reply::real_opencode2_a_stopped_reply_stored_before_the_rule_stays_as_it_was",
    # See probes/harness-llm-runner-conformance/README.md for CK_SUBC_BIN and the
    # selected KIT_HOST prerequisites.
    "harness-llm-runner-conformance::live real_runner_conformance",
    # Reader samples for opening a chat at either of two replies. The capture names a new
    # per-host output folder in THALAMUS_AROUND_MESSAGE_CAPTURE and uses the same pinned
    # daemon, selected host and loopback model as real_runner_conformance.
    "harness-llm-runner-conformance::live real_runner_around_message_capture",
    "harness-llm-runner-conformance::live real_runner_preflight_spawn",
    # Two Claude Code sessions with different tool-result formats on one runner.
    "harness-llm-runner-conformance::live real_claude_dispatch_result_formats_do_not_leak_between_sessions",
    # The daemon-loss survivor control: the same pinned daemon and OpenCode 2 with
    # KIT_RESTART_SURVIVAL=1 (README, "Capabilities and crash cuts").
    "harness-llm-runner-conformance::live daemon_loss_survivor_control",
    # Set `THALAMUS_OPENCODE2_BIN` to an independently obtained and verified OpenCode 2.0.26
    # executable. The current Linux fetcher does not stage it. Install Python 3 and `lsof`;
    # no existing listener is needed. Readiness, auth, stop and failed-bridge refusal; the bridge token
    # stays out of the model's shell tool and the server's launch environment; and SIGKILL
    # escalation, which reports the process groups that tools started outside the server's
    # own group without signalling them.
    "thalamus-harness-opencode host::tests::real_opencode2_private_host",
    "thalamus-harness-opencode host::tests::real_opencode2_bridge_token_stays_out_of_tool_shell",
    "thalamus-harness-opencode host::tests::real_opencode2_kill_escalation_reports_tool_groups",
    # THALAMUS_CLAUDE_CODE_BIN: Claude Code 2.1.332 with private HOME and data, cache, state and config folders, a
    # dummy key, and the spike's stand-in model (probes/claude-code-spike/standin.py, python3):
    # a plan tool runs through the module's MCP server and tool lane, and every request carries
    # only the plan's system text and tools; a call held past Claude Code's idle limit is kept
    # alive by the server's progress, and its long description and result arrive whole.
    "thalamus-harness-module claude_code::mcp::tests::real::real_claude_code_runs_a_plan_tool_and_its_requests_carry_only_the_plan",
    "thalamus-harness-module claude_code::mcp::tests::real::real_claude_code_waits_out_a_held_call_and_reads_its_whole_result",
    # The real program gives up on a held call when the time that the module sets for it is over.
    "thalamus-harness-module claude_code::mcp::tests::real::real_claude_code_ends_a_held_call_at_the_time_its_environment_names",
    # How the pinned Claude Code in `THALAMUS_CLAUDE_CODE_BIN` stores a call refused under
    # `--permission-mode dontAsk` (its row's permission decision) and the calls the
    # module's gate refuses (its fixed texts).
    "thalamus-harness-module claude_code::mcp::tests::real::real_claude_code_marks_a_refused_calls_result_row",
}

# The fall-back auth path cannot be tested live before the native vault bridge is approved.
NATIVE_SIGN_IN = {
    "thalamus-harness-module antigravity::host::tests::antigravity_fallback_real_native_sign_in",
}

# Tests that print release-mode timing and write-volume samples, not pass/fail
# correctness claims. Running them in CI's debug build would measure a different workload.
LOCAL_BENCHMARKS = {
    # Bounded intake of a disposable 100,000-message personal OpenCode chat.
    "thalamus-harness-module personal::apps::chat_list::tests::own_chat_list_measures_one_hundred_thousand_messages",
    # One payer sweep with the watermark behind and past a large payer store.
    "thalamus-harness-module runner_tests::payer_tests::payer_sweep_cost_at_300k_records",
    # The module's process CPU per Pi model step at 1,000 and 150,000 journal entries,
    # in release mode with --nocapture: the per-step cost a compaction runner must keep
    # flat as a session grows.
    "thalamus-harness-module pi_head::open::tests::pi_step_cost_at_1k_and_150k_entries",
    # The same per-step cost for a Claude Code session under a compaction view, part by
    # part (the gateway's step path, the host's pass, the notice and the provider's read),
    # at 1,000, 150,000 and 500,000 entries taking turns step by step, in release mode with
    # --nocapture; THALAMUS_COST_OUT names the folder its raw data goes to.
    "thalamus-harness-module runner::tests_claude_code::step_cost::claude_code_step_cost_at_1k_150k_and_500k_entries",
    # How the module's memory and time grow as a long Pi history is handed over in batches.
    "thalamus-harness-module pi_head::open::tests::pi_history_handover_memory",
    # How long session.adopt takes on a Pi head while a 117,000-entry journal is handed
    # over in batches, against the longest batch and the whole handover.
    "thalamus-harness-module runner_tests::runner_tests_adopt_speed::pi_adopt_during_a_long_journal_handover",
    # The same per-turn cost for an OpenCode 2 head, with OpenCode 2.4.3 in
    # THALAMUS_OPENCODE2_BIN and the history imported through the server's import route.
    "thalamus-harness-module runner::tests_opencode2_real::opencode2_turn_cost_at_1k_and_150k_messages",
    # Whether an OpenCode 2 turn costs more after many turns: an aged and a fresh head, interleaved.
    "thalamus-harness-module runner::tests_opencode2_real::opencode2_turn_cost_by_turns_taken",
    # The plugin's whole hook and module wait for asked and unasked tool-result requests
    # on an OpenCode 2 head, by window size (100, 500 and 1,000 messages), with OpenCode
    # 2.4.3 in THALAMUS_OPENCODE2_BIN. Release, alone.
    "thalamus-harness-module runner::tests_opencode2_real::opencode2_unasked_step_cost_by_window_size",
    # What many worker-shaped sessions at once cost the shared OpenCode 2 server: its CPU
    # per model step and the turns' times, at the session counts THALAMUS_LOAD_SESSIONS
    # lists. Linux (reads /proc), --nocapture, alone.
    "thalamus-harness-module runner::tests_opencode2_real::load::opencode2_server_cost_by_concurrent_capped_sessions",
    # What each model request's step answer and its compaction part cost on a Pi head
    # through Pi's step route, by the same window sizes. Release mode, --nocapture, alone.
    "thalamus-harness-module pi_head::open::tests::pi_step_compaction_cost_by_window_size",
    # How much memory a kept OpenCode 2 transcript takes per byte of its JSON, and against
    # the estimate its budget counts, read from the process's resident memory on Linux.
    "thalamus-harness-module opencode2::tests::kept_transcript_memory_per_json_byte",
    # Where a model request's compaction step spends its time, phase by phase, over a
    # 500-message window of OpenCode 2 and Pi rows on an in-memory host, in release mode
    # with --nocapture.
    "thalamus-harness-runner runner::compaction::cost_tests::a_steps_compaction_time_split_by_phase_on_a_500_message_window",
    # What a compaction provider's reads of entries before the window cost on a
    # 6,000-message session of OpenCode 2 and Pi rows on an in-memory host, against the
    # whole-transcript read each replaces, in release mode with --nocapture.
    "thalamus-harness-runner runner::compaction::before_tests::reads_before_the_window_on_a_6000_message_session",
    # How long the media backfill's scan of OpenCode 2's own database takes, page by page,
    # over one session of 160,000 messages in OpenCode 2.2.3's shape, with --nocapture.
    "thalamus-harness-module opencode2::stored_media::tests::scan_cost_on_a_160000_message_session",
    # What the media backfill costs when it gives OpenCode 2 records short of part digests
    # the ones intake gives now, over one session of 100,000 messages: the start's naming,
    # each step and the whole pass, and the longest read of the session meanwhile, with
    # --nocapture.
    "thalamus-harness-runner runner::store::media_backfill::tests::part_digest_backfill_cost_on_100000_messages",
    # What reading a Pi head's journal costs at 1,000 and 150,000 entries, read by read:
    # time and bytes read, in release mode with --nocapture.
    "thalamus-harness-pi content::tests::journal_read_cost_at_1k_and_150k_entries",
    # What reading a Pi head's stdout costs for a reply streamed as 1,000 and 150,000
    # text-update records, in release mode with --nocapture.
    "thalamus-harness-module pi_hosted::rpc::tests::stdout_read_cost_at_1k_and_150k_records",
    # What the routing observation outbox adds to each account observation: one insert
    # when it is made and one delete once routing has it, each in its own transaction on
    # a file-backed store, over 5,000 observations, in release mode with --nocapture.
    "thalamus-harness-runner routing::tests::outbox_write_cost_per_observation",
    # Records bus bodies for synthetic successful account observations to a supplied directory.
    "thalamus-harness-runner routing::tests::record_route_fact_limit_samples",
    "thalamus-harness-runner routing::tests::record_route_fact_success_samples",
    # Writer occupancy for one billing publication over 900 synthetic 14 KB session
    # records; run alone on Linux with --ignored --nocapture, with no timing assertion.
    "thalamus-harness-module runner_tests::runner_billing_tests::writer_hold_for_900_sessions",
    # Snapshot reads, installs, byte sizes and timing of isolated and overlapping billing
    # changes at several store sizes; run alone on Linux with --ignored --nocapture.
    "thalamus-harness-runner runner::billing::tests::billing_publication_workload",
    # Process CPU per watcher tick with 1,300 settled sessions and five running ones on
    # the stand-in host, over one whole backstop pass; release mode with --nocapture.
    "thalamus-harness-runner runner::tests_sweep_sets::sweep_cost_with_1300_idle_and_5_busy_sessions",
    # Process CPU and store-read accounting with frozen tool plans and 200ms intake
    # writes, over a backstop pass; run alone in release mode with --nocapture.
    "thalamus-harness-module runner_tests::runner_tests_sweep_cost_module::sweep_cost_with_frozen_plans_and_intake",
    # Warm-cache scan and indexed lookup timings over 170,000 calls; no timing threshold.
    "thalamus-harness-runner runner::store::records::submit_call_index_tests::submit_call_lookup_cost_at_170000_calls",
}

# Explicit capacity proofs, run on Linux with --ignored --nocapture. 175,000 synthetic
# rows exceed SQLite's single-value limit (prints time, peak RSS and database/WAL size).
LOCAL_CAPACITY = {
    # Real OpenCode 2.4.3 imported-history measurements, one size per isolated Linux
    # release test process, with a loopback model and output capture.
    "thalamus-harness-module runner::tests_opencode2_real::long_session_cost::opencode2_runner_cost_at_48000_messages",
    "thalamus-harness-module runner::tests_opencode2_real::long_session_cost::number_fill_cost::opencode2_number_fill_host_cost",
    "thalamus-harness-module runner::tests_opencode2_real::long_session_cost::opencode2_runner_cost_at_123000_messages",
    "thalamus-harness-module runner::tests_opencode2_real::long_session_cost::opencode2_runner_cost_at_240000_messages",
    # An imported chat's whole history taken in from the server (prints the whole time,
    # each part's, the store's writes by call site, and the time per 1,000 messages).
    "thalamus-harness-module runner::tests_opencode2_real::long_session_cost::intake_cost::opencode2_first_intake_cost_at_2000_messages",
    "thalamus-harness-module runner::tests_opencode2_real::long_session_cost::intake_cost::opencode2_first_intake_cost_at_20000_messages",
    "thalamus-harness-module runner::tests_opencode2_real::long_session_cost::intake_cost::opencode2_first_intake_cost_at_60000_messages",
    "thalamus-harness-module runner::tests_opencode2_real::long_session_cost::intake_cost::opencode2_first_intake_cost_at_140000_messages",
    "thalamus-harness-module runner::tests_opencode2_real::long_session_cost::intake_cost::opencode2_first_intake_cost_of_2000_messages_typed_since",
    "thalamus-harness-module runner::tests_opencode2_real::long_session_cost::intake_cost::opencode2_first_intake_cost_of_20000_messages_typed_since",
    # A moved session's 123,000 rows taken in from its rows file while a small session
    # runs turns (prints the intake's time and longest write, the turns' times, peak
    # memory and the requests made of the server).
    "thalamus-harness-module runner::tests_opencode2_real::long_session_cost::opencode2_moved_rows_intake_cost_at_123000_messages",
    "thalamus-harness-runner runner::store::entries::tests::stores_175000_entries_beyond_single_value_limit_and_pages",
    # Deleting a million rows of tables nothing reads at module start, in short batches
    # (prints the total time and the longest batch).
    "thalamus-harness-runner runner::store::unread_rows::tests::reclaims_a_million_unread_rows_in_short_batches",
    # Deleting a dead history line of 200,000 entries in writes of at most 5,000 rows
    # (prints the rows per second and the longest write).
    "thalamus-harness-runner runner::store::dead_lines::tests::deletes_a_line_of_200000_entries_in_short_writes",
}

# Ignored tests another test runs as a separate process: each does nothing unless the
# variable its parent sets is present. They run whenever their parent runs, in CI too.
MODULE_PROCESSES = {
    # The module processes vault_relay::identity_tests start the way the daemon starts a
    # module (inheriting the launch-nonce pipe that proves its identity to the daemon, with
    # the daemon's `SUBC_*` environment variables set); each starts one host and
    # reports what that host holds.
    "thalamus-harness-module vault_relay::identity_tests::opencode2_module",
    "thalamus-harness-module pi_hosted::tests::identity::pi_head_module",
    "thalamus-harness-module vault_relay::identity_tests::claude_code_module",
    "thalamus-harness-module vault_relay::identity_tests::compatibility_candidate_module",
    "thalamus-harness-module wire::registration::tests::supervised_start",
}

# Run by hand against a running module, when its vault relay is first switched on: one read
# through the relay with the live vault behind it. It prints ids and record versions only.
LIVE_CANARIES = {
    "thalamus-harness-module vault_relay::tests::relay::canary_reads_through_a_running_relay",
}

# Explicit Linux fork/exec stress proof: five minutes of concurrent fixture writers
# and unrelated children, rather than a timing-sensitive assertion in ordinary CI.
LOCAL_STRESS = {
    "thalamus-harness test_support::executable_tests::executable_writer_survives_concurrent_fork_exec_stress",
}

# Ignored tests that compile only with the module's `test-support` feature, because they
# use its test-only helpers. The real-host suites, run with that feature, run them.
TEST_SUPPORT_ONLY = {
    # A person's OpenCode, with its database read beside its answers.
    "thalamus-harness-module person_store_real::real_person_store_matches_http_before_and_after_shutdown",
    # A picture that a tool read, listed under its call on each host.
    "thalamus-harness-module pi_hosted::tests::real::read_tool::real_pi_read_png_tool_media_refs",
    "thalamus-harness-module pi_hosted::tests::real::read_tool::real_pi_hands_on_the_webp_of_a_tool_as_it_is",
    "thalamus-harness-module runner::tests_opencode2_real::read_tool::real_opencode2_read_png_tool_media_refs",
    "thalamus-harness-module runner::tests_opencode2_real::read_tool::real_opencode2_hands_on_the_webp_of_a_tool_as_it_is",
    "thalamus-harness-module runner::tests_claude_code_real::read_tool::real_claude_code_read_png_tool_media_refs",
    "thalamus-harness-module runner::tests_claude_code_real::read_tool::real_claude_code_hands_on_the_webp_of_a_tool_as_it_is",
    "thalamus-harness-module antigravity::host::tests_real::pictures::real_antigravity_hands_on_the_webp_of_a_tool_as_it_is",
    # A company gateway credential through the real CLI, and the payer row of its call.
    "thalamus-harness-module runner::tests_claude_code_real::real_claude_code_uses_a_per_credential_company_gateway_and_writes_its_payer_row",
}

WINDOWS_ONLY = {
    "thalamus-harness process_identity::owned_windows::tests::node_reads_the_inherited_token_from_descriptor_three",
    "thalamus-harness-module personal::apps::tests::windows_real::real_personal_windows_opencode_2_6_7_turn_matches_its_store",
    "thalamus-harness-module personal::apps::tests::windows_real::real_personal_windows_opencode_2_7_0_turn_matches_its_store",
    "thalamus-harness-module personal::apps::tests::windows_real::real_personal_windows_pi_1_12_0_turn_matches_its_store",
}

# Tests that need a company's policy on the computer, which only the systems with a place for one
# of their own compile. Run by name on a throwaway machine that has such a policy.
SYSTEM_POLICY = {
    "thalamus-harness-module claude_code::host::managed_settings::tests::real_policy_that_the_system_keeps_is_found",
}

REGISTERED = (
    CORPUS_REPLAYS | LOCAL_ROLLBACK_PROBES | LOCAL_RESTORE_TRIALS | LOCAL_HOST_BINARY | NATIVE_SIGN_IN | LOCAL_BENCHMARKS | LOCAL_CAPACITY | MODULE_PROCESSES | LIVE_CANARIES | LOCAL_STRESS
)

# These tests are compiled only on Linux, so their registered names are absent from
# other platforms' listings by design. A new Linux-only module not named here shows up
# on other platforms as VANISHED until the register is updated.
CONFORMANCE_LIVE = "harness-llm-runner-conformance::live "
LINUX_ONLY_MODULES = (
    CONFORMANCE_LIVE,
    "thalamus-harness-module pi_hosted::tests::identity::",
    "thalamus-harness-module restore_install::trial_tests::",
    "thalamus-harness-module runner::import::tests_real::opencode2::both_programs::",
    "thalamus-harness-module runner::import::tests_real::opencode2::converted::",
    "thalamus-harness-module runner::tests_claude_code_real::spend_limit::",
    "thalamus-harness-module vault_relay::identity_tests::",
    "thalamus-harness-opencode host::tests::",
)
for module in LINUX_ONLY_MODULES:
    assert any(name.startswith(module) for name in REGISTERED), f"no registered test in {module!r}"

PI_HOSTED = "thalamus-harness-module pi_hosted::tests::real::"
PI_HOSTED_UNIX_ONLY = tuple(PI_HOSTED + name for name in (
    "real_hosted_pi_head_runs_restarts_and_stops",
    "real_hosted_pi_with_closed_stdin_retries_once_then_reads_not_delivered",
    "real_hosted_pi_head_runs_a_run_without_a_variant_at_the_default_level_after_a_restart",
    "plugin_loader::",
))


def on_this_platform(names: set[str]) -> set[str]:
    """`names` without the tests that this platform doesn't compile."""
    if sys.platform == "linux":
        return names
    absent = LINUX_ONLY_MODULES
    if sys.platform == "win32":
        absent += PI_HOSTED_UNIX_ONLY + ("thalamus-harness-module runner::import::tests_real::pi::",)
    else:
        absent += (PI_HOSTED,)
    return {name for name in names if not name.startswith(absent)}


REGISTERED = on_this_platform(REGISTERED)
TEST_SUPPORT_ONLY = on_this_platform(TEST_SUPPORT_ONLY)
if sys.platform == "win32":
    REGISTERED |= WINDOWS_ONLY
if sys.platform in ("win32", "darwin"):
    REGISTERED |= SYSTEM_POLICY

WORKSPACE = ["--workspace", "--lib", "--bins"]
CONFORMANCE = [
    "--manifest-path", "probes/harness-llm-runner-conformance/Cargo.toml", "--test", "live",
]
# Each build whose tests are listed: its name, what is listed of it, and the ignored tests
# it must have, no more and no fewer. The one with the feature takes the options of CI's
# unit tests, so that CI lists the test programs it has just built.
BUILDS = (
    ("default features", [WORKSPACE, CONFORMANCE], REGISTERED),
    (
        "test-support",
        [[*WORKSPACE, "--features", "thalamus-harness-module/test-support"]],
        {name for name in REGISTERED if not name.startswith(CONFORMANCE_LIVE)} | TEST_SUPPORT_ONLY,
    ),
)


def listed_in(run_ignored: str, selection: list[str]) -> set[str]:
    # --locked: a stale lockfile must fail this check. Without it, cargo quietly rewrites
    # the lockfile, which dirties the checkout and hides the staleness from everyone else.
    result = subprocess.run(
        [
            "cargo",
            "nextest",
            "list",
            "--locked",
            *selection,
            "--color",
            "never",
            f"--run-ignored={run_ignored}",
        ],
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        # The cause comes after the compile progress lines, so the tail says what failed.
        print(f"cargo nextest list failed:\n{result.stderr.strip()[-4000:]}", file=sys.stderr)
        sys.exit(2)
    # One fully qualified name per line, already in the form a filter accepts.
    return {
        stripped
        for line in result.stdout.splitlines()
        if (stripped := ANSI.sub("", line).strip())
    }


def main() -> int:
    return max(check(*build) for build in BUILDS)


def check(build: str, selections: list[list[str]], registered: set[str]) -> int:
    """Compare the ignored tests of one build with those registered for it."""
    print(f"{build}:")
    ignored = set().union(*(listed_in("ignored-only", selection) for selection in selections))
    every = set().union(*(listed_in("all", selection) for selection in selections))

    # A filter returning nothing must be shown capable of returning something,
    # or an empty result reads as a clean workspace when it may mean the list
    # command changed shape and nothing was examined at all.
    if not every:
        print(
            "no workspace lib/bins or conformance --test live tests found at all -- "
            "the listing command or its output format has changed",
            file=sys.stderr,
        )
        return 2

    unlisted = sorted(ignored - registered)
    departed = sorted(registered - ignored)

    # A registered replay can leave the ignored set two ways, and only one is benign.
    # If the test is still in the full listing it simply lost its #[ignore] and the
    # registry needs a line removed. Otherwise the test is no longer listed. For
    # example, removing a module declaration can remove its whole test file from
    # the suite without making the remaining tests fail.
    vanished = [name for name in departed if name not in every]
    unignored = [name for name in departed if name in every]

    for name in unignored:
        print(f"  NOTE     {name}\n           no longer ignored; drop it from CORPUS_REPLAYS")

    if vanished:
        for name in vanished:
            print(f"  VANISHED  {name}")
        print(
            "\nA registered corpus replay is no longer in the test listing at all, so it is\n"
            "not merely un-ignored -- it is gone, and nothing failed to say so. The usual\n"
            "cause is a deleted `mod <file>_tests;` declaration, which silently removes every\n"
            "test in that file.\n"
            "\n"
            "Restore the declaration, or delete the name from CORPUS_REPLAYS in this file if\n"
            "the test was removed deliberately. A test that now compiles only with the\n"
            "module's test-support feature belongs in TEST_SUPPORT_ONLY.",
            file=sys.stderr,
        )
        return 1

    if not unlisted:
        print(
            f"checked {len(every)} unit tests: "
            f"{len(ignored)} ignored, all registered (corpus, local binary, or release benchmark)"
        )
        return 0

    for name in unlisted:
        print(f"  RUNS NOWHERE  {name}")
    print(
        "\nCI skips ignored tests in workspace lib/bins and in the standalone\n"
        "conformance `--test live` target.\n"
        "\n"
        "For a workspace lib/bin test, move it to tests/ if it belongs in the\n"
        "workspace's --run-ignored=all run. If it genuinely needs\n"
        "the local capture corpus, add it to CORPUS_REPLAYS in this file with the\n"
        "environment variable it reads. A test that compiles only with the module's\n"
        "test-support feature belongs in TEST_SUPPORT_ONLY."
    )
    return 1


if __name__ == "__main__":
    sys.exit(main())
