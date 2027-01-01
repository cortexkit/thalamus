//! What stays of a chat's record and of its sends after the chat was erased: whose they were,
//! their ids, and how they ended. So a late repeat of a send is recognized and not sent, and the
//! harness's own copy of the chat can still be found and deleted.
//!
//! Every member of the records is named here, without `..`. A member added to one of them
//! doesn't compile until somebody has decided whether it can hold what a person, a model or a
//! caller wrote.

use super::super::{delivery::OrderedSend, host::Launch, SendRecord, SessionRecord};

pub(super) fn forget_session_content(session: &mut SessionRecord) {
    let SessionRecord {
        launch,
        registrations,
        senders,
        turn_end_word,
        baseline,
        frozen,
        compaction,
        host_model,
        relaunch_failure,
        change,
        step_items,
        // Whose the chat was, its ids and numbers, names of modules, tools and models, times
        // and fixed words.
        harness: _,
        project_root: _,
        session: _,
        lineage: _,
        lineage_no: _,
        history_version: _,
        excluded_message_ids: _,
        stopped_message_ids: _,
        owner: _,
        head_scope: _,
        billing_owner: _,
        billing_owner_changed: _,
        key: _,
        launch_commit: _,
        host: _,
        content: _,
        parked: _,
        parked_recovery: _,
        restore_recovery: _,
        registrations_generation: _,
        plan_identity: _,
        readers: _,
        reply_method: _,
        answer_check: _,
        admission_send_id: _,
        retention: _,
        retention_policy: _,
        released: _,
        release_kept_history: _,
        last_activity: _,
        launches: _,
        expired_at: _,
        serving_facts: _,
        lineage_generation: _,
        head_selection: _,
        render_tags: _,
        awaiting_adopt: _,
        history_intake_open,
        live_folder,
        incarnation: _,
        ended_reason: _,
        tool_result_step: _,
        turn_notes: _,
        head: _,
        hosted_since: _,
        user_grants: _,
        imported_calls: _,
        serves_server_fallback: _,
        signs_after: _,
        own_signs: _,
        changed_messages: _,
        hold: _,
    } = session;
    *history_intake_open = false;
    *live_folder = None;
    forget_launch_content(launch);
    // The plan and what its providers answered: system text, tools and their parameters, which
    // can all quote the chat.
    registrations.clear();
    *senders = Default::default();
    *turn_end_word = None;
    *frozen = Default::default();
    *compaction = None;
    *host_model = None;
    **change = Default::default();
    step_items.clear();
    baseline.items.clear();
    baseline.absent_items.clear();
    baseline.tool_names.clear();
    baseline.user_commands.clear();
    baseline.effective = None;
    baseline.pending = None;
    baseline.rungs = None;
    baseline.session_capabilities.clear();
    // The host's words.
    *relaunch_failure = None;
}

fn forget_launch_content(launch: &mut Launch) {
    let Launch {
        bootstrap,
        selections,
        scope,
        model,
        variant,
        submit,
        open_surface,
        session_ref: _,
        project_root: _,
        native_id: _,
        server: _,
        open_id: _,
        no_tools: _,
        agent: _,
        host_text_rules: _,
        private_host_paths: _,
        owner_session: _,
        owner_principal: _,
    } = launch;
    *bootstrap = Default::default();
    *selections = Default::default();
    *scope = None;
    *model = None;
    *variant = None;
    // The caller's schema, with its descriptions.
    *submit = None;
    *open_surface = None;
}

pub(super) fn forget_send_content(send: &mut SendRecord) {
    let SendRecord {
        prompt,
        structured_request,
        ordered,
        // Digests of the request's members, ids, times and fixed words.
        fields: _,
        directives: _,
        send_id: _,
        sender: _,
        lineage: _,
        delivery: _,
        run_id: _,
        delivery_id: _,
        state: _,
        delivered: _,
        first: _,
        accepted_at: _,
        reconcile_deadline_ms: _,
        host_wait: _,
        send_awaits: _,
        wait_for_account: _,
        refuses_limit: _,
        prompt_bytes: _,
        changed_by: _,
        client_message_id: _,
        route_decision_id: _,
        requested_tier: _,
        temperature: _,
        persistent: _,
        agent_id: _,
        routing_checked: _,
        interrupt_target: _,
        interrupt_started: _,
        model: _,
        marks: _,
        redelivered: _,
        pi_replay: _,
        not_delivered: _,
        notice_maps: _,
        reminder: _,
    } = send;
    *prompt = None;
    // The caller's schema, with its descriptions.
    *structured_request = None;
    if let Some(ordered) = ordered {
        forget_ordered_content(ordered);
    }
}

fn forget_ordered_content(ordered: &mut OrderedSend) {
    let OrderedSend {
        dedupe_key,
        tool_result,
        in_answer,
        proof_error,
        turn_note_skipped,
        modes: _,
        sender: _,
        expires_at_ms: _,
        landed_as: _,
        promoted: _,
        pi_resume: _,
        template: _,
        staged: _,
        withdraw_requested: _,
        tool_result_passed: _,
        offered: _,
        proof_id: _,
        requeued: _,
    } = ordered;
    *dedupe_key = None;
    // Both keep the message's own words, as they stand in a tool's result.
    *tool_result = None;
    *in_answer = None;
    // The host's words, which can quote the message.
    *proof_error = None;
    // That it was skipped stays; why is told in the sign-in plugin's words.
    if let Some(skipped) = turn_note_skipped {
        skipped.reason.clear();
    }
}
