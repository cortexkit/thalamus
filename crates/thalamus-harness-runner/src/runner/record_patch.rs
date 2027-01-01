//! Writing a session's record back after work done without the session's lock.
//!
//! An operation that reads a session's record, lets go of the session's lock to wait on
//! its host or a provider (`session_io` and its variants), and then writes the record it
//! read back whole puts back every member another operation changed in the meantime: a
//! plan change accepted, a model selected, a head adopted. Such an operation keeps the
//! record as it read it instead. When it writes, [`RecordPatch::between`] names the
//! members it changed, and [`Runner::write_patch`] sets only those on the record as the
//! store holds it, read inside the write's own transaction. Every other member keeps the
//! stored value, whoever wrote it.
//!
//! A patch replaces, it doesn't merge: a member both the operation and another writer
//! changed takes the operation's value. So members that different operations change
//! independently are tracked one by one rather than as the whole they belong to: the
//! launch, the head selection, the plan-change state, and the plan members frozen at
//! admission (by key). Launch commit bookkeeping is transferred separately. The
//! launch's server and open surface are not patched.
use super::{
    head_selection::HeadSelection, host::Launch, session_change::ChangeState, store, Error, Runner,
    SessionRecord,
};
use serde_json::Value;

#[cfg(test)]
#[path = "tests/lost_updates.rs"]
mod lost_updates;

/// Every member of a session record a patch tracks, handed to `$then`. A member is
/// listed under `whole` when it is patched as one value, or under the member it is part
/// of. `frozen` is tracked by key, apart from this list. Adding a member to the record,
/// its launch, its head selection or its change state doesn't compile until it is listed
/// here ([`listed`]).
macro_rules! session_members {
    ($then:ident) => {
        $then! {
            whole: [harness, project_root, session, lineage, lineage_no, history_version,
                owner, head_scope, billing_owner, billing_owner_changed, key, host, content, parked, parked_recovery, restore_recovery,
                registrations, registrations_generation, plan_identity, senders, readers, turn_end_word, reply_method, answer_check, baseline, admission_send_id,
                retention, retention_policy, released, release_kept_history, hold, last_activity, launches, expired_at, compaction, serving_facts,
                lineage_generation, host_model, render_tags, awaiting_adopt, history_intake_open, incarnation,
                ended_reason, relaunch_failure, tool_result_step, turn_notes, head,
                hosted_since, step_items, user_grants, imported_calls, excluded_message_ids,
                stopped_message_ids, serves_server_fallback, changed_messages, signs_after, own_signs, live_folder],
            launch: [session_ref, project_root, model, variant, bootstrap, selections, scope,
                native_id, open_id, no_tools, submit, agent, host_text_rules, private_host_paths,
                owner_session, owner_principal],
            head_selection: [plan, current, model_switched_at_ms, asked, model_change, model_offer],
            change: [pending, mid_run, refreshes, policy_sends, flush_sends, flush_requested, ride_due,
                tools_digest, relaunch_abort, relaunch_abort_run, pending_since_ms, reconcile,
                  last_request, notes, noted, run_hooks, replayed_notes, plan_without_effort],
        }
    };
}

/// Names every listed member in a pattern, so a member missing from
/// [`session_members`] is a compile error.
macro_rules! listed_members {
    (whole: [$($w:ident),*], launch: [$($l:ident),*], head_selection: [$($h:ident),*],
        change: [$($c:ident),*],) => {
        fn listed(record: &SessionRecord) {
            let SessionRecord { $($w: _,)* launch, launch_commit: _, head_selection, change, frozen: _ } = record;
            let Launch { $($l: _,)* open_surface: _, server: _ } = launch;
            let HeadSelection { $($h: _,)* } = head_selection;
            let ChangeState { $($c: _,)* } = &**change;
        }
    };
}
session_members!(listed_members);

/// The listed members `read` and `edited` hold differently, by name.
macro_rules! changed_members {
    (whole: [$($w:ident),*], launch: [$($l:ident),*], head_selection: [$($h:ident),*],
        change: [$($c:ident),*],) => {
        fn changed(read: &SessionRecord, edited: &SessionRecord) -> Vec<&'static str> {
            let mut changed = Vec::new();
            $(if read.$w != edited.$w {
                changed.push(stringify!($w));
            })*
            $(if read.launch.$l != edited.launch.$l {
                changed.push(concat!("launch.", stringify!($l)));
            })*
            $(if read.head_selection.$h != edited.head_selection.$h {
                changed.push(concat!("head_selection.", stringify!($h)));
            })*
            $(if read.change.$c != edited.change.$c {
                changed.push(concat!("change.", stringify!($c)));
            })*
            changed
        }
    };
}
session_members!(changed_members);

/// Sets the members named in `changed` on `stored` to `edited`'s values.
macro_rules! set_members {
    (whole: [$($w:ident),*], launch: [$($l:ident),*], head_selection: [$($h:ident),*],
        change: [$($c:ident),*],) => {
        fn set(changed: &[&'static str], edited: &SessionRecord, stored: &mut SessionRecord) {
            $(if changed.contains(&stringify!($w)) {
                stored.$w = edited.$w.clone();
            })*
            $(if changed.contains(&concat!("launch.", stringify!($l))) {
                stored.launch.$l = edited.launch.$l.clone();
            })*
            $(if changed.contains(&concat!("head_selection.", stringify!($h))) {
                stored.head_selection.$h = edited.head_selection.$h.clone();
            })*
            $(if changed.contains(&concat!("change.", stringify!($c))) {
                stored.change.$c = edited.change.$c.clone();
            })*
        }
    };
}
session_members!(set_members);

/// What an operation changed on a session record it read: the members it set, with the
/// values it set them to.
#[derive(Debug)]
pub(super) struct RecordPatch {
    /// Boxed: a patch is held across waits on the host, inside futures that already
    /// hold several session records.
    edited: Box<SessionRecord>,
    changed: Vec<&'static str>,
    /// The frozen plan members it set (`Some`) or removed (`None`), by key.
    frozen: Vec<(String, Option<Value>)>,
}

impl RecordPatch {
    /// The members `edited` holds differently from `read`, the record as the operation
    /// read it before changing its own copy.
    pub(super) fn between(read: &SessionRecord, edited: &SessionRecord) -> Self {
        listed(edited);
        let mut frozen: Vec<(String, Option<Value>)> = edited
            .frozen
            .iter()
            .filter(|(key, value)| read.frozen.get(*key) != Some(*value))
            .map(|(key, value)| (key.clone(), Some(value.clone())))
            .collect();
        frozen.extend(
            read.frozen
                .keys()
                .filter(|key| !edited.frozen.contains_key(*key))
                .map(|key| (key.clone(), None)),
        );
        let mut next = Box::new(edited.clone());
        next.launch_commit = edited.launch_commit.transfer();
        Self {
            edited: next,
            changed: changed(read, edited),
            frozen,
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.changed.is_empty() && self.frozen.is_empty() && !self.edited.launch_commit.pending()
    }

    /// The members this patch sets, by name (`frozen.<key>` for a frozen plan member).
    #[cfg(any(test, feature = "test-seams"))]
    pub(super) fn members(&self) -> Vec<String> {
        self.changed
            .iter()
            .map(|member| (*member).to_owned())
            .chain(self.frozen.iter().map(|(key, _)| format!("frozen.{key}")))
            .collect()
    }

    /// Set the changed members and transfer launch commit bookkeeping, leaving the
    /// other stored members as they are.
    pub(super) fn apply(&self, stored: &mut SessionRecord) {
        set(&self.changed, &self.edited, stored);
        stored.launch_commit = self.edited.launch_commit.transfer();
        if !self.frozen.is_empty() {
            let frozen = stored.frozen.make_mut();
            for (key, value) in &self.frozen {
                match value {
                    Some(value) => {
                        frozen.insert(key.clone(), value.clone());
                    }
                    None => {
                        frozen.remove(key);
                    }
                }
            }
        }
    }
}

type CheckedPatch<T, R> = Option<Result<(SessionRecord, T), R>>;

impl Runner {
    /// Write `patch` onto the session's record as the store holds it when the write
    /// runs, read inside the write's own transaction, then run `also` in that transaction
    /// with the record as written. Answers that record, or `None` when the session has no
    /// record any more. An empty patch writes no record, but `also` still runs.
    pub(super) fn write_patch<T>(
        &self,
        reference: &str,
        patch: &RecordPatch,
        also: impl FnOnce(&mut store::Tx<'_>, &SessionRecord) -> rusqlite::Result<T>,
    ) -> Result<Option<(SessionRecord, T)>, Error> {
        Ok(self
            .write_patch_checked(
                reference,
                patch,
                |_, _| Ok::<_, rusqlite::Error>(Ok::<_, std::convert::Infallible>(())),
                also,
            )?
            .map(|result| match result {
                Ok(written) => written,
                Err(impossible) => match impossible {},
            }))
    }

    /// Like `write_patch`, but validate against the unpatched record before writing
    /// anything. A rejected check ends the transaction without changing the session.
    pub(super) fn write_patch_checked<T, R>(
        &self,
        reference: &str,
        patch: &RecordPatch,
        check: impl FnOnce(&store::Tx<'_>, &SessionRecord) -> rusqlite::Result<Result<(), R>>,
        also: impl FnOnce(&mut store::Tx<'_>, &SessionRecord) -> rusqlite::Result<T>,
    ) -> Result<CheckedPatch<T, R>, Error> {
        // The record is answered as `Runner::session` reads it: a moved session's tags are
        // never rendered, whatever its stored flag says, and a written record stores that,
        // as a write of the record `Runner::session` answered always did.
        let withheld = self.tags_withheld(&patch.edited)?;
        let now = self.now();
        self.store.write(reference, |tx| {
            let Some(mut stored) = tx.session::<SessionRecord>()? else {
                return Ok(None);
            };
            if let Err(refusal) = check(tx, &stored)? {
                return Ok(Some(Err(refusal)));
            }
            if withheld && stored.host.is_some() {
                stored.render_tags = false;
            }
            if !patch.is_empty() {
                patch.apply(&mut stored);
                tx.put_session(&stored, now)?;
            }
            let value = also(tx, &stored)?;
            Ok(Some(Ok((stored, value))))
        })
    }

    /// Whether `session` is a moved session whose tags this destination must not render,
    /// as [`Runner::session`] decides it.
    fn tags_withheld(&self, session: &SessionRecord) -> Result<bool, Error> {
        let Some(host) = &session.host else {
            return Ok(false);
        };
        self.store
            .moved_tags(&thalamus_harness::frozen_ref::frozen_ref(
                &session.harness,
                &session.project_root,
                &host.native_id.0,
            ))
    }
}
