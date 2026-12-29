//! Whether a model request that follows a tool result has anything to ask the module for.
//!
//! A host's plugin can reuse the previous request and append to it without asking
//! the module for a new plan. For a request following a tool result, reasons to ask
//! include:
//!
//! - a send waits for a model request that carries a tool result (`request_rides`);
//! - the session's compaction provider handed over a view that isn't applied yet;
//! - the session's prompt cache is proven expired, which is a cause to ask the provider
//!   for a view ([`Runner::cache_expired`]);
//! - the model provider refused one of the session's requests as too long, and the ride
//!   that followed brought no view: the next request rides on the refusal again
//!   (`refused`, [`crate::neutral::store::KeptRefusal`]);
//! - this module instance hasn't had the session's Setup answered (it started while the
//!   session's run was under way, or the provider refused the last one): the next step
//!   sends Setup;
//! - this module instance has answered no request of the session yet (the host's
//!   endpoint knows this, and says `fresh`);
//! - routing changed the exact output cap since the last answer to the plugin (`limit`).
//!
//! A session that may be forked asks no more than any other: a fork's base is the request
//! the plugin kept, not one the module answered (`runner::fork`).
//!
//! So each settled tool call's answer says whether one of them holds
//! ([`Runner::step_asks`]), and each answered step says what the plugin can check alone
//! until the next one ([`Asks`]): whether every request of the run must ask.
//!
//! A request's size is never a reason to ask. The runner's estimate of it decides
//! nothing (compaction contract RD4): the request goes out, and only the model
//! provider's own length refusal makes the session ask its compaction provider for a
//! smaller view (`refused`, below).
//!
//! The plugin acts on this when a step's answer says so (`act`); OpenCode 2's and Pi's
//! answers always do.
use super::*;
use serde::Serialize;

/// What a step's answer tells the plugin about the requests after it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Asks {
    /// Every request of this run asks: the caller set a step limit or an output limit,
    /// which are counted and enforced where a step is answered.
    pub every_step: bool,
    /// Why this step asked the session's compaction provider for a view, when it did.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub rode: Vec<String>,
    /// This step sent the provider a Setup.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub set_up: bool,
    /// The plugin is to act on what it works out: a request with nothing to ask for
    /// goes out without asking. Unset, it asks every time and only reports.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub act: bool,
}

impl Asks {
    /// From a step: why it asked the compaction provider for a view, and whether the run
    /// has a limit. No size goes in: the plugins treat an answer without `room_bytes` as
    /// having no size to check, so a request never asks because of its size.
    pub fn of(rode: Vec<String>, every_step: bool) -> Self {
        Self {
            every_step,
            rode,
            set_up: false,
            act: false,
        }
    }

    /// The same, for a plugin that is to act on it when `act`.
    pub fn act(mut self, act: bool) -> Self {
        self.act = act;
        self
    }

    /// The same, for a step that sent the provider a Setup when `set_up`.
    pub fn set_up(mut self, set_up: bool) -> Self {
        self.set_up = set_up;
        self
    }
}

impl Runner {
    /// Remember what a successful step or run-start surface told the plugin. An answer
    /// without an exact cap is distinct from a session this instance hasn't answered.
    pub fn record_answered_output(&self, session_ref: &str, limits: &Value) {
        let exact = (limits["output_exact"] == true)
            .then(|| limits["max_output_tokens"].as_u64())
            .flatten();
        self.answered_output_caps
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(session_ref.to_owned(), exact);
    }

    fn output_cap_changed(&self, session_ref: &str) -> Result<bool, crate::Error> {
        let answered = self
            .answered_output_caps
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session_ref)
            .copied();
        let Some(answered) = answered else {
            // The endpoint's `fresh` reason covers the first request after a restart.
            return Ok(false);
        };
        self.store.snapshot(session_ref, |tx| {
            // Until this run is admitted, the plugin uses the cap from its run-start surface.
            let Some(limits) = self.admitted_run_in(tx)?.and_then(|run| run.routed_limits) else {
                return Ok(false);
            };
            let caller = tx
                .session_projection::<(Option<Shared<Map<String, Value>>>, serde::de::IgnoredAny)>(
                    &["$.frozen", "$.lineage"],
                )?
                .and_then(|(frozen, _)| {
                    let frozen = frozen?;
                    run_params::of_session(&frozen).max_output_tokens
                });
            Ok(limits.exact_output(caller) != answered)
        })
    }

    /// Why the session's next model request must ask the module before it goes out, when
    /// something waits that only a step's answer delivers: `send`, `setup`, `view` or
    /// `cache`, `limit` for a changed routed cap, `model` for a newly picked model or speed
    /// (the plugin can't see a speed alone), or `refused` for a length refusal its
    /// next request rides on again.
    /// `unknown` when the store couldn't be read for one of these, so the request asks and
    /// the step finds out. Being forkable adds no reason: a fork starts from the request
    /// the plugin kept, so the head's requests need not ask the module to make that
    /// request a fork's base.
    pub fn step_asks(&self, session_ref: &str) -> Option<&'static str> {
        match self.send_waits_for_a_result(session_ref) {
            Ok(true) => return Some("send"),
            Ok(false) => {}
            Err(_) => return Some("unknown"),
        }
        match self.output_cap_changed(session_ref) {
            Ok(true) => return Some("limit"),
            Ok(false) => {}
            Err(_) => return Some("unknown"),
        }
        self.session_asks(session_ref, None)
    }

    /// Why the first model request of the run a prompt starts must ask the module, when
    /// the prompt is admitted. These are all the reasons:
    ///
    /// - `stopped`: the prompt follows a run that a caller stopped, and only an answer says
    ///   that its unfinished reply is left out ([`Runner::follows_a_stop`]);
    /// - `resume`: a restart cut the run, which needs a full step;
    /// - `plan`: a pending plan change has work at this run's start
    ///   ([`Runner::run_start_owes_plan`]);
    /// - `steer`: a send waits to join the run as a steer, which only an asked step delivers
    ///   ([`Runner::steer_waits`]);
    /// - `structured_output`: the run has structured output;
    /// - `effort_change`: a compacted session's new effort loses its cache;
    /// - `tier_change`: its outgoing service priority changes;
    /// - what [`Runner::step_asks`] names except `send` and `limit`: a send has no tool result
    ///   to ride at a run's start, and the surface already answers the cap.
    ///
    /// `None` when the run starts with nothing to do at its first request, which then
    /// appends the prompt to the session's last request like any other.
    pub fn run_start_asks(&self, session_ref: &str) -> Option<&'static str> {
        match self.follows_a_stop(session_ref) {
            Ok(true) => return Some("stopped"),
            Err(_) => return Some("unknown"),
            Ok(false) => {}
        }
        match self.restart_needs_full_step(session_ref) {
            Ok(true) => return Some("resume"),
            Err(_) => return Some("unknown"),
            Ok(false) => {}
        }
        let managed = match self.session(session_ref) {
            Ok(Some(session)) => {
                if self.run_start_owes_plan(session_ref, &session.change) {
                    return Some("plan");
                }
                match self.steer_waits(session_ref) {
                    Ok(true) => return Some("steer"),
                    Ok(false) => {}
                    Err(_) => return Some("unknown"),
                }
                // A run with structured output adds its own tool or answer schema to the
                // surface, which the session's last request didn't go out with.
                match self.structured_run(session_ref) {
                    Ok(Some(run)) if run.structured_request.is_some() => {
                        return Some("structured_output")
                    }
                    // Only this run's requests carry its temperature or reasoning mode, and
                    // no answer before it named one.
                    Ok(Some(run)) if run.temperature.is_some() || run.persistent => {
                        return Some("limit")
                    }
                    Ok(_) => {}
                    Err(_) => return Some("unknown"),
                }
                // Hosts can skip asking for an unchanged-model request. A new effort
                // that loses its cache needs the module's ride before it can go out.
                if session.compaction.is_some() {
                    match self.selection_rebuild_at_start(
                        session_ref,
                        &session,
                        super::plan_notes::RunStart::Host,
                        None,
                    ) {
                        Ok(Some(reason)) => return Some(reason),
                        Ok(None) => {}
                        Err(_) => return Some("unknown"),
                    }
                }
                session.compaction.is_some()
            }
            Ok(None) | Err(_) => return Some("unknown"),
        };
        self.session_asks(session_ref, Some(managed))
    }

    /// Whether a pending plan change has work at a run's first request: it applies there
    /// (`immediately`, a flush, or a reconcile point already reached),
    /// or a note telling of it is owed (`notes_until_rebuild`, no note for this change in
    /// place), or it changes nothing but applying it stops listing a note the session
    /// lists. A change pending without any of these does nothing at a run's start that the
    /// request wouldn't ask for by itself: a request to another model asks (`model`),
    /// and a rewrite of the history's first message comes with a new view or an undo,
    /// which make the request ask too. So such a run's first request goes out unasked, as
    /// it would with nothing pending.
    fn run_start_owes_plan(
        &self,
        session_ref: &str,
        change: &super::session_change::ChangeState,
    ) -> bool {
        if change.flush_requested || change.reconcile.is_some() {
            return true;
        }
        let Some(pending) = &change.pending else {
            return false;
        };
        // A change that only advances the generation can be committed by run-start
        // bookkeeping if no note needs to be removed, added or replayed, and the run's
        // first request then goes out unasked. Not a change that adds a compaction
        // provider: from its first step on the session is compacted, and the provider's
        // Setup goes out with a step the module answers.
        if change.applies_without_reconcile(pending) {
            return pending.compaction_added.is_some();
        }
        pending.policy == cortexkit_role_llm_runner::rungs::IMMEDIATELY
            || !self.pending_note_texts(session_ref, change).is_empty()
    }

    /// Whether the session's active run already holds a stored reply: a model request of
    /// that run is then not its first, whatever the module has seen of the run. A run's
    /// first request may have gone out without asking, and a later one that asks need not
    /// follow a tool result (it can carry a message that joined the run). `false` while
    /// no run is active.
    pub fn run_has_a_reply(&self, session_ref: &str) -> Result<bool, Refusal> {
        let Some(session) = self.session(session_ref)? else {
            return Ok(false);
        };
        let Some(run) = self.active_run_id(session_ref) else {
            return Ok(false);
        };
        Ok(self.store.read(session_ref, |tx| {
            Ok(tx
                .last_assistant_index_of_run(&session.lineage, &run)?
                .is_some())
        })?)
    }

    /// What makes the session's next request ask whether or not it carries a tool
    /// result. `managed` is whether the session's plan names a compaction provider, when
    /// the caller already read its record.
    fn session_asks(&self, session_ref: &str, managed: Option<bool>) -> Option<&'static str> {
        match self.run_models(session_ref) {
            Ok(Some(models)) if models.changing() => return Some("model"),
            Ok(_) => {}
            Err(_) => return Some("unknown"),
        }
        if let Some(compaction) = self.compaction() {
            // A session whose plan names a compaction provider is set up again by each
            // module instance, at the first step that instance answers. Asked for every
            // settled tool call, so it reads that one member, not the whole record.
            let managed = match managed {
                Some(managed) => managed,
                None => match self.store.read(session_ref, |tx| {
                    tx.session_projection::<(Option<serde::de::IgnoredAny>, serde::de::IgnoredAny)>(
                        &["$.compaction", "$.lineage"],
                    )
                }) {
                    Ok(members) => members.is_some_and(|(compaction, _)| compaction.is_some()),
                    Err(_) => return Some("unknown"),
                },
            };
            if managed && !compaction.sessions.set_up_here(session_ref) {
                return Some("setup");
            }
            match compaction.sessions.view_waits(session_ref) {
                Ok(true) => return Some("view"),
                Ok(false) => {}
                Err(_) => return Some("unknown"),
            }
            match compaction.sessions.refusal_rides(session_ref) {
                Ok(true) => return Some("refused"),
                Ok(false) => {}
                Err(_) => return Some("unknown"),
            }
        }
        self.cache_expired(session_ref, self.now())
            .then_some("cache")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runner::compaction::rig::{surface, Rig, Shape};

    /// A session whose plan names a compaction provider owes its Setup until this module
    /// instance has had one answered, and a view the provider hands over waits for the
    /// session's next step: either makes the next request ask. Once the step has run,
    /// nothing waits.
    #[tokio::test]
    async fn a_session_asks_while_its_setup_is_owed_and_while_a_view_waits() {
        let shape = Shape::Opencode2;
        let (system, tools) = surface();
        let mut rig = Rig::new(shape, shape.turns(0, 6, 3, 1_000)).await;
        rig.index();
        assert_eq!(rig.runner.step_asks(&rig.key), Some("setup"));
        rig.step(&system, &tools).await;
        assert_eq!(rig.runner.step_asks(&rig.key), None);

        let kept = rig.next() - 6;
        rig.hand_over(kept).await;
        assert_eq!(rig.runner.step_asks(&rig.key), Some("view"));
        rig.step(&system, &tools).await;
        assert_eq!(rig.runner.step_asks(&rig.key), None);
    }

    /// A run's first request has something to ask for while the session's Setup is owed,
    /// while a view waits and while a plan change is pending; a send that waits for a
    /// tool result is no reason at a run's start, though it is for the request that
    /// follows a tool result.
    #[tokio::test]
    async fn a_runs_first_request_asks_for_what_a_run_start_owes() {
        let shape = Shape::Opencode2;
        let (system, tools) = surface();
        let mut rig = Rig::new(shape, shape.turns(0, 6, 3, 1_000)).await;
        rig.index();
        assert_eq!(rig.runner.run_start_asks(&rig.key), Some("setup"));
        rig.step(&system, &tools).await;
        assert_eq!(rig.runner.run_start_asks(&rig.key), None);

        let kept = rig.next() - 6;
        rig.hand_over(kept).await;
        assert_eq!(rig.runner.run_start_asks(&rig.key), Some("view"));
        rig.step(&system, &tools).await;
        assert_eq!(rig.runner.run_start_asks(&rig.key), None);

        let flush = |requested: bool| {
            rig.runner
                .store
                .write(&rig.key, |tx| {
                    let mut session: SessionRecord = tx.session()?.unwrap();
                    session.change.flush_requested = requested;
                    tx.put_session(&session, 1)?;
                    Ok(())
                })
                .unwrap();
        };
        flush(true);
        assert_eq!(rig.runner.run_start_asks(&rig.key), Some("plan"));
        assert_eq!(rig.runner.step_asks(&rig.key), None);
        flush(false);
        assert_eq!(rig.runner.run_start_asks(&rig.key), None);
        assert_eq!(
            rig.runner.run_start_asks("no-such-session"),
            Some("unknown")
        );
    }

    /// A pending plan change makes a run's first request ask only when it has work there:
    /// a note owed, or the change applying. Once its note is in place, and for a change
    /// that waits for a prefix rebuild, the run starts with nothing to ask for.
    #[tokio::test]
    async fn a_pending_plan_change_asks_at_a_run_start_only_for_its_note_or_to_apply() {
        use cortexkit_role_llm_runner::plan_notes::NOTES_UNTIL_REBUILD;
        use cortexkit_role_llm_runner::rungs::{IMMEDIATELY, ON_PREFIX_REBUILD};
        let shape = Shape::Opencode2;
        let (system, tools) = surface();
        let mut rig = Rig::new(shape, shape.turns(0, 6, 3, 1_000)).await;
        rig.index();
        rig.step(&system, &tools).await;
        let now = rig.runner.now();
        let set = |policy: &str, since_ms: u64, noted: bool| {
            rig.runner
                .store
                .write(&rig.key, |tx| {
                    let mut session: SessionRecord = tx.session()?.unwrap();
                    session.change.pending = Some(pending(policy));
                    session.change.pending_since_ms = Some(since_ms);
                    session.change.notes = if noted {
                        vec![serde_json::from_value(serde_json::json!({
                            "generation": 2, "run_id": "earlier-run", "after": "msg_a",
                            "texts": ["Answer in French from now on."], "form": "system",
                            "route": "anthropic/claude-opus-5-5", "at_ms": since_ms}))
                        .unwrap()]
                    } else {
                        Vec::new()
                    };
                    tx.put_session(&session, 1)?;
                    Ok(())
                })
                .unwrap();
        };
        // A note is owed: the run's first request places it.
        set(NOTES_UNTIL_REBUILD, now, false);
        assert_eq!(rig.runner.run_start_asks(&rig.key), Some("plan"));
        // Its note is in place from an earlier run: nothing to do at this run's start.
        set(NOTES_UNTIL_REBUILD, now, true);
        assert_eq!(rig.runner.run_start_asks(&rig.key), None);
        // No age makes it apply: a week later the run still starts with nothing to ask.
        rig.advance(7 * 24 * 60 * 60 * 1000);
        assert_eq!(rig.runner.run_start_asks(&rig.key), None);
        let now = rig.runner.now();
        // A change that waits for a prefix rebuild has no note, and applies when the
        // request asks for its own reason.
        set(ON_PREFIX_REBUILD, now, false);
        assert_eq!(rig.runner.run_start_asks(&rig.key), None);
        set(IMMEDIATELY, now, false);
        assert_eq!(rig.runner.run_start_asks(&rig.key), Some("plan"));
    }

    #[tokio::test]
    async fn a_no_surface_change_never_makes_the_first_request_ask() {
        let shape = Shape::Opencode2;
        let (system, tools) = surface();
        let mut rig = Rig::new(shape, shape.turns(0, 6, 3, 1_000)).await;
        rig.index();
        rig.step(&system, &tools).await;
        for policy in cortexkit_role_llm_runner::rungs::ALL
            .iter()
            .copied()
            .chain([cortexkit_role_llm_runner::plan_notes::NOTES_UNTIL_REBUILD])
        {
            rig.runner
                .store
                .write(&rig.key, |tx| {
                    let mut session: SessionRecord = tx.session()?.unwrap();
                    let mut change = pending(policy);
                    change.tools_changed = false;
                    change.system_changed = false;
                    change.removed.clear();
                    change.system_note = None;
                    session.change.pending = Some(change);
                    session.change.pending_since_ms = Some(0);
                    tx.put_session(&session, 1)
                })
                .unwrap();
            rig.advance(7 * 24 * 60 * 60 * 1000);
            assert_eq!(rig.runner.run_start_asks(&rig.key), None, "{policy}");
        }
    }

    /// A change that adds a compaction provider asks at a run's start even when it
    /// changes no surface: the step that applies it sends the provider its Setup.
    #[tokio::test]
    async fn a_change_adding_a_compaction_provider_asks_at_a_run_start() {
        let shape = Shape::Opencode2;
        let (system, tools) = surface();
        let mut rig = Rig::new(shape, shape.turns(0, 6, 3, 1_000)).await;
        rig.index();
        rig.step(&system, &tools).await;
        rig.runner
            .store
            .write(&rig.key, |tx| {
                let mut session: SessionRecord = tx.session()?.unwrap();
                let mut change = pending(cortexkit_role_llm_runner::rungs::ON_PREFIX_REBUILD);
                change.tools_changed = false;
                change.system_changed = false;
                change.removed.clear();
                change.system_note = None;
                change.compaction_added = Some(Box::new(
                    serde_json::from_value(serde_json::json!({
                        "provider": "magic-context", "preset": "head"}))
                    .unwrap(),
                ));
                session.change.pending = Some(change);
                session.change.pending_since_ms = Some(rig.runner.now());
                tx.put_session(&session, 1)
            })
            .unwrap();
        assert_eq!(rig.runner.run_start_asks(&rig.key), Some("plan"));
    }

    /// Even on an unchanged surface the first request asks if it owes the model a
    /// correction or if it must replay a note that the previous request discarded.
    #[tokio::test]
    async fn a_no_surface_change_asks_to_deliver_or_replay_a_note() {
        let shape = Shape::Opencode2;
        let (system, tools) = surface();
        let mut rig = Rig::new(shape, shape.turns(0, 6, 3, 1_000)).await;
        rig.index();
        rig.step(&system, &tools).await;
        let set = |lost: Option<u64>| {
            rig.runner
                .store
                .write(&rig.key, |tx| {
                    let mut session: SessionRecord = tx.session()?.unwrap();
                    let mut change =
                        pending(cortexkit_role_llm_runner::plan_notes::NOTES_UNTIL_REBUILD);
                    change.generation = 3;
                    change.tools_changed = false;
                    change.system_changed = false;
                    change.removed.clear();
                    change.system_note = Some("Go back to the original language.".into());
                    session.change.pending = Some(change);
                    session.change.noted = Some(
                        serde_json::from_value(serde_json::json!({
                            "system": "not-the-applied-system-digest", "removed": [],
                        }))
                        .unwrap(),
                    );
                    session.change.notes = vec![serde_json::from_value(serde_json::json!({
                        "generation": 2, "run_id": "earlier-run", "after": "msg_a",
                        "texts": ["Answer in French from now on."], "form": "system",
                        "route": "anthropic/claude-opus-5-5", "at_ms": 1, "lost_at_ms": lost}))
                    .unwrap()];
                    tx.put_session(&session, 1)
                })
                .unwrap();
        };
        set(None);
        assert_eq!(rig.runner.run_start_asks(&rig.key), Some("plan"));
        set(Some(2));
        assert_eq!(rig.runner.run_start_asks(&rig.key), Some("plan"));
    }

    /// A pending change under `policy`, generation 2, changing the system text with a note
    /// and removing one tool.
    fn pending(policy: &str) -> super::super::session_change::PendingPlan {
        serde_json::from_value(serde_json::json!({
            "generation": 2, "policy": policy, "plan_identity": "p2", "accepted_lineage": "l1",
            "selections": [], "tools": [], "tools_changed": true,
            "baseline": {"items": [], "tool_names": [], "accepted_generation": 2,
                "applied_generation": 0, "rungs": {"tools": [], "system_text": []}},
            "system_note": "Answer in French from now on.", "system_changed": true,
            "removed": ["bash"],
        }))
        .unwrap()
    }

    /// Naming a fork caller gives a session's requests nothing more to ask for.
    #[tokio::test]
    async fn a_session_that_can_be_forked_has_no_more_to_ask() {
        let shape = Shape::Opencode2;
        let (system, tools) = surface();
        let mut rig = Rig::new(shape, shape.turns(0, 6, 3, 1_000)).await;
        rig.index();
        rig.step(&system, &tools).await;
        assert_eq!(rig.runner.step_asks(&rig.key), None);

        // A session that may be forked asks no more than any other: a fork's base is the
        // request the plugin kept.
        rig.runner
            .store
            .write(&rig.key, |tx| {
                tx.put_fork_callers(&["callosum".to_owned()])?;
                Ok(())
            })
            .unwrap();
        assert_eq!(rig.runner.step_asks(&rig.key), None);
    }

    /// An answer never names a room to grow in: the plugins read an absent `room_bytes`
    /// as no size check, so no request asks because of the runner's size estimate.
    #[test]
    fn an_answer_names_no_room_so_size_never_makes_a_request_ask() {
        assert_eq!(
            serde_json::to_value(Asks::of(Vec::new(), true)).unwrap(),
            serde_json::json!({"every_step": true})
        );
        assert_eq!(
            serde_json::to_value(Asks::of(vec!["OverLimit".into()], false)).unwrap(),
            serde_json::json!({"every_step": false, "rode": ["OverLimit"]})
        );
        assert_eq!(
            serde_json::to_value(Asks::of(Vec::new(), false).set_up(true)).unwrap(),
            serde_json::json!({"every_step": false, "set_up": true})
        );
        assert_eq!(
            serde_json::to_value(Asks::of(Vec::new(), false).act(true)).unwrap(),
            serde_json::json!({"every_step": false, "act": true})
        );
    }
}
