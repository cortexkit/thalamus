//! Merging a host observation pass's record with writes other operations committed
//! while the pass held no session lock.

use super::*;

/// A host observation pass reads the session, releases the session lock for host I/O,
/// and writes the record back at its end. Other operations can commit to the record in
/// that window: a plan change accepted or applied (`session.refresh`, an in-place
/// install), a host restarted on a new plan, the model or session file a Pi head
/// reported, a head's adoption. Each field such an operation writes that the stored
/// record now holds differently from what the pass read was changed meanwhile, and the
/// stored value wins, so the pass's write never puts back what another operation
/// replaced. Fields the pass alone changed keep its value.
pub(crate) fn carry_concurrent_writes(
    original: &SessionRecord,
    stored: &SessionRecord,
    session: &mut SessionRecord,
) {
    // Every member of the record, by name: a member added later doesn't compile until
    // it is put in one of these groups.
    let SessionRecord {
        // Written by other operations while the pass waits on its host: carried below.
        change: _,
        baseline: _,
        plan_identity: _,
        senders: _,
        readers: _,
        turn_end_word: _,
        reply_method: _,
        answer_check: _,
        step_items: _,
        user_grants: _,
        changed_messages: _,
        launch: _,
        project_root: _,
        frozen: _,
        registrations: _,
        registrations_generation: _,
        host: _,
        content: _,
        host_model: _,
        launches: _,
        relaunch_failure: _,
        tool_result_step: _,
        turn_notes: _,
        head_selection: _,
        head_scope: _,
        billing_owner: _,
        billing_owner_changed: _,
        live_folder: _,
        retention: _,
        retention_policy: _,
        released: _,
        release_kept_history: _,
        hold: _,
        compaction: _,
        serving_facts: _,
        excluded_message_ids: _,
        stopped_message_ids: _,
        // `session.adopt` of a head records its owner.
        owner: _,
        awaiting_adopt: _,
        history_intake_open: _,
        // Startup recovery clears these once it has done what they ask.
        parked_recovery: _,
        restore_recovery: _,
        // A change to any of these makes the pass's host I/O stale (`io_phase`), so the
        // pass never writes over one; it may set `parked` itself.
        lineage: _,
        lineage_no: _,
        key: _,
        lineage_generation: _,
        parked: _,
        expired_at: _,
        ended_reason: _,
        render_tags: _,
        // A send that lands while the pass waits sets it too: the later time is kept.
        last_activity: _,
        // Set when the record is made, and never changed after.
        harness: _,
        session: _,
        admission_send_id: _,
        incarnation: _,
        head: _,
        hosted_since: _,
        // Written only by `move-sessions`, with the module stopped.
        imported_calls: _,
        // The store consumes `launch_commit`; it is not part of the stored record.
        launch_commit: _,
        // Kept by the store's session transaction, whatever a writer's copy holds.
        history_version: _,
        serves_server_fallback: _,
        signs_after: _,
        own_signs: _,
    } = stored;
    macro_rules! carry {
        ($($field:ident).+) => {
            if stored.$($field).+ != original.$($field).+ {
                session.$($field).+ = stored.$($field).+.clone();
            }
        };
    }
    if stored.change != original.change {
        // The pass consumes a stopped run's reason when that run ends; keep it consumed.
        let consumed = original.change.relaunch_abort.is_some()
            && session.change.relaunch_abort.is_none()
            && stored.change.relaunch_abort == original.change.relaunch_abort;
        session.change = stored.change.clone();
        if consumed {
            session.change.relaunch_abort = None;
            session.change.relaunch_abort_run = None;
        }
    }
    carry!(baseline);
    carry!(plan_identity);
    carry!(senders);
    carry!(readers);
    carry!(turn_end_word);
    carry!(reply_method);
    carry!(answer_check);
    carry!(step_items);
    carry!(user_grants);
    carry!(changed_messages);
    // A step writes it, and a pass can run beside the step.
    carry!(signs_after);
    carry!(own_signs);
    carry!(launch);
    carry!(project_root);
    carry!(frozen);
    carry!(registrations);
    carry!(registrations_generation);
    carry!(host);
    carry!(content);
    carry!(host_model);
    carry!(launches);
    carry!(relaunch_failure);
    carry!(tool_result_step);
    carry!(turn_notes);
    carry!(head_selection);
    carry!(head_scope);
    carry!(billing_owner);
    carry!(billing_owner_changed);
    carry!(live_folder);
    carry!(hold);
    carry!(retention);
    carry!(retention_policy);
    carry!(released);
    carry!(release_kept_history);
    carry!(owner);
    carry!(awaiting_adopt);
    carry!(history_intake_open);
    carry!(parked_recovery);
    carry!(restore_recovery);
    carry!(excluded_message_ids);
    carry!(stopped_message_ids);
    // A plan change replaces the item's composition, or adds an item to a session that
    // had none; the pass itself never changes it.
    carry!(compaction);
    carry!(serving_facts);
    // Expiry counts from the session's last activity, so the pass never moves it back to
    // the time it read before a send that landed meanwhile.
    session.last_activity = session.last_activity.max(stored.last_activity);
}
