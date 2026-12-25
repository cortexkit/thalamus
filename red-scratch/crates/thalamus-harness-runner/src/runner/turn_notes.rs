//! Turn notes: the turn-scoped system reminder a send can go out as (llm-runner
//! `delivery_order`) on a host whose plugin renders each model request itself and asks
//! the module first (OpenCode 2, Pi), and whose Anthropic auth plugin writes the provider
//! request. Its delivery list mode is `turn_system_cleared`, the contract's name for it
//! since llm-runner 0.8.29, while `TURN_SYSTEM_CLEARED` is on, as it ships, and
//! `turn_system` while it is off; the note itself is the same either way.
//!
//! A note is a send's text that goes out as a turn-scoped system message placed right
//! after the tool results a model request carries; the provider clears it at the next
//! user message. The runner decides and remembers; the auth plugin renders. At a model
//! request that sends a tool result for the first time, a send whose list reaches
//! the note mode before any other mode possible there lands as a note when all of these
//! hold: the send's text was rendered from a plan template (only plan-vouched text may go
//! out with system authority), the text fits the auth plugin's limit
//! ([`MAX_TEXT_BYTES`]), and the auth plugin has reported that the request's model takes
//! turn notes. Otherwise the list falls through to its next mode, as
//! `delivery_order::choose` does, and a list naming only the note mode stays queued.
//!
//! A landed note keeps the same record a `tool_result` send keeps (`request_rides`): the
//! tool call it follows, its exact text and when it landed, with `landed_as` naming the
//! note mode. It writes no transcript entry. The landing's text and placement are
//! reused whenever a later request still lists the note, so the note itself doesn't
//! change bytes in a prefix the provider has already seen. Readers
//! see it as a notice on that call and the compaction provider in the call's `delivered`
//! list, as for a ride; only the form it went out in differs.
//!
//! Each model request's surface answer lists every live note of the session in landing
//! order (`turn_notes`), and the plugin hands that list to the auth plugin through the
//! routing accessor's `turn_notes()`. The auth plugin renders from history on every
//! request, so a note missing from a later list would vanish from that request and break
//! its cache. A note stops being listed only once the request no longer renders its call's
//! result (a compaction view dropped that turn), or once the auth plugin reported it
//! skipped. Notes are never appended to the tool result as a ride's text is. A note that
//! landed as `turn_system_cleared` also follows the compaction view library's rule for
//! that form (`render::cleared_ride`): a request to a model the auth plugin reported
//! takes no notes leaves it out ([`lists_note`]).
//!
//! The auth plugin reports through the routing accessor's `report`, which the plugin
//! forwards with the session's id: `{kind: "turn_notes_supported", model, supported}`,
//! sent once per session and model and again when the answer changes, so it is kept
//! durably on the session record; and `{kind: "turn_note_skipped", after_tool_use_id,
//! reason}`, recorded on each note placed after that call. A model it never reported
//! counts as unsupported. Note text is never logged.
//!
//! On Pi the same plugin also places plan notes (`plan_notes`), which only it can put in
//! the request at their place, and reports about them through the same accessor:
//! `{kind: "plan_notes_supported", model, supported}`, kept like turn-note support, and
//! `{kind: "plan_note_unanchored", after}`, a note whose anchor message the plugin
//! couldn't find in a request (the extension names the anchor by its entry id).
use super::tool_result::{Landing, SEPARATOR};
use super::*;
use cortexkit_compaction_view::render::PlanItem;
use cortexkit_role_llm_runner::delivery_order::Mode;

/// The most bytes of UTF-8 text a note may carry: the auth plugin renders nothing
/// longer, so a longer send falls through to its next listed mode instead.
pub const MAX_TEXT_BYTES: usize = 16 * 1024;

/// The report kinds the auth plugin sends about turn notes.
pub(crate) mod kinds {
    pub const SUPPORTED: &str = "turn_notes_supported";
    pub const SKIPPED: &str = "turn_note_skipped";
    pub const PLAN_SUPPORTED: &str = "plan_notes_supported";
    pub const PLAN_UNANCHORED: &str = "plan_note_unanchored";
}

/// What the session's auth plugin reported about turn notes, kept on the session record.
/// The plugin reports each model once and again only when its answer changes, and its
/// process may outlive this module, so the answers must survive a restart.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Support {
    /// The latest answer for each model, by the model id the host names it with.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub models: BTreeMap<String, bool>,
    /// The model of the session's newest model request, as the plugin named it. A queued
    /// send is held for the next request only while this model takes notes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current: Option<String>,
    /// The latest answer for each model on whether the plugin places plan notes
    /// (`plan_notes_supported`), by the same model id. Only a plugin that places a host's
    /// plan notes itself (Pi's) reports it.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub plan_models: BTreeMap<String, bool>,
}

impl Support {
    pub(crate) fn is_empty(&self) -> bool {
        self.models.is_empty() && self.current.is_none() && self.plan_models.is_empty()
    }

    /// The plan-note form a request to `model` takes where the auth plugin places the
    /// notes: an in-array system message, for a model the plugin reported it places them
    /// for. `None` for any other model, or no model.
    pub(crate) fn plan_note_form(&self, model: Option<&str>) -> Option<&'static str> {
        model
            .and_then(|model| self.plan_models.get(model))
            .copied()
            .unwrap_or(false)
            .then_some(super::plan_notes::forms::SYSTEM)
    }

    /// Whether `model` takes turn notes. A model with no report yet, or no model at all,
    /// does not.
    pub fn supports(&self, model: Option<&str>) -> bool {
        model
            .and_then(|model| self.models.get(model))
            .copied()
            .unwrap_or(false)
    }

    /// Whether the model of the session's newest model request takes turn notes.
    pub(crate) fn supports_current(&self) -> bool {
        self.supports(self.current.as_deref())
    }

    /// Whether the auth plugin reported that `model` takes no turn notes. A model it
    /// never reported, or no model at all, is not known to take none.
    pub(crate) fn takes_none(&self, model: Option<&str>) -> bool {
        model.and_then(|model| self.models.get(model)) == Some(&false)
    }
}

/// The auth plugin left a note out of a request, as it reported: `reason` exactly as
/// given (for example `anchor_missing` or `before_user_message`), and when the runner
/// recorded it. A skipped note is no longer listed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Skip {
    pub reason: String,
    pub at: u64,
}

/// A note as the auth plugin receives it: the provider's id of the tool call whose result
/// it follows, and its text.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct TurnNote {
    pub after_tool_use_id: String,
    pub text: String,
}

/// Whether a send carrying `text` may go out as a note, the model aside: only text
/// rendered from a plan template may take system authority, and only text the auth
/// plugin will render.
pub(crate) fn eligible(ordered: &super::delivery::OrderedSend, text: &str) -> bool {
    ordered.template.is_some() && text.len() <= MAX_TEXT_BYTES
}

/// Whether a landed send went out as a note rather than appended to its tool result.
pub(crate) fn is_note(send: &SendRecord) -> bool {
    note_mode(send).is_some()
}

/// The mode a note landed as, recorded once when it landed: `turn_system_cleared`, the
/// name OpenCode 2 and Pi give their notes while `TURN_SYSTEM_CLEARED` is on, or
/// `turn_system` while it is off. `None` for a send that isn't a note. Both are the
/// same cleared system message, placed the same way; only the name a reader is served
/// differs, and a note keeps the name it landed under.
pub(crate) fn note_mode(send: &SendRecord) -> Option<Mode> {
    send.ordered
        .as_ref()
        .and_then(|ordered| ordered.landed_as)
        .filter(|mode| matches!(mode, Mode::TurnSystem | Mode::TurnSystemCleared))
}

/// Whether a request lists the note `send` landed as, by the compaction view library's
/// rule for a ride delivered as `turn_system_cleared` (`render::cleared_ride`): listed,
/// for the auth plugin to place as a cleared system message, where the route may clear
/// it (`route_clears`), and left out everywhere else, never appended to its result or
/// sent as a lasting system message. Whether a route clears is finally the auth plugin's
/// call as it writes the request: it places a listed note only on a model it confirms.
/// A note that landed as `turn_system` bypasses this route check. The caller still
/// filters notes whose tool result isn't rendered or whose skip has been recorded.
fn lists_note(send: &SendRecord, route_clears: bool) -> bool {
    use cortexkit_compaction_view::render::{cleared_ride, RideRender};
    use cortexkit_role_compaction::part::RideForm;
    match note_mode(send) {
        Some(Mode::TurnSystemCleared) => {
            cleared_ride(RideForm::TurnSystemCleared, route_clears) == RideRender::Cleared
        }
        Some(_) => true,
        None => false,
    }
}

/// The provider's id for the tool call a landing follows, as the request body carries
/// it. On OpenCode 2 the landing's call key is `<message id>/<call id>`, and the stored
/// call id is the provider's; on Pi the call key is already the call's id (`toolCallId`).
pub(crate) fn tool_use_id(landing: &Landing) -> &str {
    landing
        .call_key
        .strip_prefix(&format!("{}/", landing.mid))
        .unwrap_or(&landing.call_key)
}

/// A note's text: exactly what the send carried, without the separator a landing record
/// keeps in front of it.
fn note_text(landing: &Landing) -> &str {
    landing
        .rendered
        .strip_prefix(SEPARATOR)
        .unwrap_or(&landing.rendered)
}

/// Removes the rides of `notes` from a render plan's `items`, so the plugin never appends
/// a note to its tool result, and answers which of them the plan rendered: a note is
/// listed only while the request still renders its call's result with the note in that
/// result's `delivered` list. `notes` holds the notes' send ids.
fn take_note_rides(
    items: &mut Value,
    notes: &std::collections::BTreeSet<&str>,
) -> std::collections::BTreeSet<String> {
    let mut rendered = std::collections::BTreeSet::new();
    for item in items.as_array_mut().into_iter().flatten() {
        // Read through `get_mut`: indexing a member an item lacks would add it.
        let parts = item.get_mut("parts").and_then(Value::as_array_mut);
        for part in parts.into_iter().flatten() {
            let Some(rides) = part.get_mut("rides").and_then(Value::as_array_mut) else {
                continue;
            };
            rides.retain(|ride| match ride["send_id"].as_str() {
                Some(id) if notes.contains(id) => {
                    rendered.insert(id.to_owned());
                    false
                }
                _ => true,
            });
            if rides.is_empty() {
                if let Some(part) = part.as_object_mut() {
                    part.remove("rides");
                }
            }
        }
    }
    rendered
}

/// The id of every send a ride in a render plan's `items` names.
fn ride_send_ids(items: &Value) -> std::collections::BTreeSet<String> {
    items
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|item| item.get("parts")?.as_array())
        .flatten()
        .filter_map(|part| part.get("rides")?.as_array())
        .flatten()
        .filter_map(|ride| ride["send_id"].as_str().map(str::to_owned))
        .collect()
}

/// [`ride_send_ids`] of a plan the caller holds as the view library's items.
fn planned_ride_send_ids(items: &[PlanItem]) -> std::collections::BTreeSet<String> {
    items
        .iter()
        .filter_map(|item| match item {
            PlanItem::Entry { parts, .. } => Some(parts),
            PlanItem::Insert { .. } => None,
        })
        .flatten()
        .flat_map(|part| &part.rides)
        .filter_map(|ride| ride.delivered.send_id.clone())
        .collect()
}

/// The notes a request lists, in landing order: those of `sends` (the session's note
/// sends) that the request's plan rendered, that no skip ended, and that the request's
/// route renders ([`lists_note`], `route_clears`).
fn listed(
    sends: &[SendRecord],
    rendered: &std::collections::BTreeSet<String>,
    route_clears: bool,
) -> Vec<TurnNote> {
    let mut notes: Vec<(&SendRecord, &Landing)> = sends
        .iter()
        .filter(|send| lists_note(send, route_clears) && rendered.contains(&send.send_id))
        .filter(|send| {
            send.ordered
                .as_ref()
                .is_some_and(|ordered| ordered.turn_note_skipped.is_none())
        })
        .filter_map(|send| Some((send, send.ordered.as_ref()?.tool_result.as_ref()?)))
        .collect();
    // Stable: notes landed by one request keep the order their sends were accepted in.
    notes.sort_by_key(|(_, landing)| landing.at);
    notes
        .into_iter()
        .map(|(_, landing)| TurnNote {
            after_tool_use_id: tool_use_id(landing).to_owned(),
            text: note_text(landing).to_owned(),
        })
        .collect()
}

impl Runner {
    /// The live notes a model request to `model` lists, in landing order, given the items
    /// of the plan it renders from (its compaction plan, or the rides-only plan of a
    /// session without one). The notes' own rides are taken out of those items: the auth
    /// plugin places a note itself, and the host plugin must not also append it to the
    /// tool result as it appends a ride's text. A note is listed only while the plan
    /// renders it as a ride on its call's result, so only the sends the plan's rides name
    /// are read: what a request reads follows its plan, never the notes and tool-result
    /// sends the session gathered over its life. A request with no plan, or a plan with no
    /// rides, reads nothing. A note that landed as `turn_system_cleared` is left out of a
    /// request to a model the auth plugin reported takes no notes ([`lists_note`]); only
    /// then is the session record read.
    pub(crate) fn request_turn_notes(
        &self,
        session_ref: &str,
        items: Option<&mut Value>,
        model: Option<&str>,
    ) -> Result<Vec<TurnNote>, Error> {
        let Some(items) = items else {
            return Ok(Vec::new());
        };
        let rides = ride_send_ids(items);
        self.turn_notes_among(session_ref, &rides, items, model)
    }

    /// The notes a request lists when its plan's rides name the sends `rides`, with the
    /// notes' own rides taken out of `sent`, the plan items its answer carries. A note is
    /// listed whichever of the plan's items its ride is on, so `sent` can be only some of
    /// them: those of the messages a request appends to what its plugin holds.
    fn turn_notes_among(
        &self,
        session_ref: &str,
        rides: &std::collections::BTreeSet<String>,
        sent: &mut Value,
        model: Option<&str>,
    ) -> Result<Vec<TurnNote>, Error> {
        if rides.is_empty() {
            return Ok(Vec::new());
        }
        let rides: Vec<&str> = rides.iter().map(String::as_str).collect();
        let sends: Vec<SendRecord> = self
            .store
            .read(session_ref, |tx| tx.turn_note_sends_among(&rides))?;
        if sends.is_empty() {
            return Ok(Vec::new());
        }
        let ids: std::collections::BTreeSet<&str> =
            sends.iter().map(|send| send.send_id.as_str()).collect();
        take_note_rides(sent, &ids);
        // Every send read is one a ride of the plan names, so the plan renders each.
        let rendered = ids.iter().map(|id| (*id).to_owned()).collect();
        let cleared = sends
            .iter()
            .any(|send| note_mode(send) == Some(Mode::TurnSystemCleared));
        let route_clears = !cleared
            || !self
                .session(session_ref)
                .map_err(|refusal| refusal.message)?
                .is_some_and(|session| session.turn_notes.takes_none(model));
        Ok(listed(&sends, &rendered, route_clears))
    }

    /// [`Self::answer_turn_notes`] for an answer the caller builds from a plan it holds as
    /// the view library's items, `plan`: every note a ride of `plan` names is listed, and
    /// the notes' rides are taken out of `sent`, the plan items the answer carries (all of
    /// them, or only the appended messages' for a request its plugin joins to what it
    /// holds).
    pub fn answer_planned_turn_notes(
        &self,
        session_ref: &str,
        answer: &mut Value,
        plan: &[PlanItem],
        sent: &mut Value,
        model: Option<&str>,
    ) -> Result<(), Error> {
        let rides = planned_ride_send_ids(plan);
        let notes = self.turn_notes_among(session_ref, &rides, sent, model)?;
        answer["turn_notes"] = serde_json::to_value(notes)?;
        Ok(())
    }

    /// Puts the live notes a model request to `model` lists in its answer, `turn_notes`,
    /// given the answer's plan (`plan` or `ride_plan`), whose own note rides are taken
    /// out. A step answer always carries the member, an empty list when there are none,
    /// so the plugin's per-session copy never outlives a note's end.
    pub fn answer_turn_notes(
        &self,
        session_ref: &str,
        answer: &mut Value,
        model: Option<&str>,
    ) -> Result<(), Error> {
        let items = if answer.get("plan").is_some() {
            answer["plan"].get_mut("items")
        } else {
            answer
                .get_mut("ride_plan")
                .and_then(|plan| plan.get_mut("items"))
        };
        let notes = self.request_turn_notes(session_ref, items, model)?;
        answer["turn_notes"] = serde_json::to_value(notes)?;
        Ok(())
    }

    /// Takes a turn-note report from the session's auth plugin, and says whether it was
    /// one. Any other report is left to routing. A malformed turn-note report is dropped.
    pub(crate) async fn take_turn_note_report(&self, session_ref: &str, report: &Value) -> bool {
        match report["kind"].as_str() {
            Some(kinds::SUPPORTED) => {
                let (Some(model), Some(supported)) = (
                    report["model"].as_str().filter(|model| !model.is_empty()),
                    report["supported"].as_bool(),
                ) else {
                    tracing::debug!(target: "runner", session = %session_ref,
                        "a malformed turn_notes_supported report was dropped");
                    return true;
                };
                if let Err(error) = self
                    .record_turn_note_support(session_ref, model, supported)
                    .await
                {
                    tracing::warn!(target: "runner", session = %session_ref, %model, %error,
                        "a turn_notes_supported report could not be recorded");
                }
                true
            }
            Some(kinds::PLAN_SUPPORTED) => {
                let (Some(model), Some(supported)) = (
                    report["model"].as_str().filter(|model| !model.is_empty()),
                    report["supported"].as_bool(),
                ) else {
                    tracing::debug!(target: "runner", session = %session_ref,
                        "a malformed plan_notes_supported report was dropped");
                    return true;
                };
                if let Err(error) = self
                    .record_plan_note_support(session_ref, model, supported)
                    .await
                {
                    tracing::warn!(target: "runner", session = %session_ref, %model, %error,
                        "a plan_notes_supported report could not be recorded");
                }
                true
            }
            Some(kinds::PLAN_UNANCHORED) => {
                match report["after"].as_str().filter(|after| !after.is_empty()) {
                    Some(after) => self.plan_notes_lost(session_ref, &[after.to_owned()]).await,
                    None => tracing::debug!(target: "runner", session = %session_ref,
                        "a malformed plan_note_unanchored report was dropped"),
                }
                true
            }
            Some(kinds::SKIPPED) => {
                let (Some(anchor), Some(reason)) = (
                    report["after_tool_use_id"]
                        .as_str()
                        .filter(|id| !id.is_empty()),
                    report["reason"].as_str(),
                ) else {
                    tracing::debug!(target: "runner", session = %session_ref,
                        "a malformed turn_note_skipped report was dropped");
                    return true;
                };
                if let Err(error) = self
                    .record_turn_note_skip(session_ref, anchor, reason)
                    .await
                {
                    tracing::warn!(target: "runner", session = %session_ref, after_tool_use_id = %anchor,
                        %error, "a turn_note_skipped report could not be recorded");
                }
                true
            }
            _ => false,
        }
    }

    /// Keeps the latest answer for `model` on the session record: the auth plugin's report,
    /// or, on a host whose requests the module renders itself (Claude Code), what the
    /// module knows of the model (`plan_notes::note_form`). An answer the record already
    /// holds writes nothing.
    pub async fn record_turn_note_support(
        &self,
        session_ref: &str,
        model: &str,
        supported: bool,
    ) -> Result<(), Error> {
        let _guard = self.lock(session_ref).await;
        let Some(mut session) = self.session(session_ref).map_err(|r| r.message)? else {
            return Ok(());
        };
        if session.turn_notes.models.get(model) == Some(&supported) {
            return Ok(());
        }
        session
            .turn_notes
            .models
            .insert(model.to_owned(), supported);
        let now = self.now();
        self.store
            .write(session_ref, |tx| tx.put_session(&session, now))?;
        tracing::info!(target: "runner", session = %session_ref, %model, supported,
            "recorded whether the model takes turn notes");
        Ok(())
    }

    /// Keeps the plugin's latest answer on whether it places plan notes for `model`. A
    /// `false` also ends the plan notes listed for requests to that model: the plugin
    /// leaves them out, so the next run's start treats the change as having no note form.
    async fn record_plan_note_support(
        &self,
        session_ref: &str,
        model: &str,
        supported: bool,
    ) -> Result<(), Error> {
        let _guard = self.lock(session_ref).await;
        let Some(mut session) = self.session(session_ref).map_err(|r| r.message)? else {
            return Ok(());
        };
        let now = self.now();
        let mut lost = 0;
        if !supported {
            for note in &mut session.change.notes {
                let to_model = note
                    .route
                    .strip_suffix(model)
                    .is_some_and(|provider| provider.ends_with('/'));
                if note.lost_at_ms.is_none() && to_model {
                    note.lost_at_ms = Some(now);
                    lost += 1;
                }
            }
        }
        if session.turn_notes.plan_models.get(model) == Some(&supported) && lost == 0 {
            return Ok(());
        }
        session
            .turn_notes
            .plan_models
            .insert(model.to_owned(), supported);
        self.store
            .write(session_ref, |tx| tx.put_session(&session, now))?;
        tracing::info!(target: "runner", session = %session_ref, %model, supported, lost,
            "recorded whether the auth plugin places plan notes for the model");
        Ok(())
    }

    /// Records the auth plugin's skip on every note placed after the call
    /// `after_tool_use_id` that no skip ended yet. The note records themselves stay as
    /// they were; the skip sits beside them on the send, and the note is no longer listed.
    async fn record_turn_note_skip(
        &self,
        session_ref: &str,
        after_tool_use_id: &str,
        reason: &str,
    ) -> Result<(), Error> {
        let _guard = self.lock(session_ref).await;
        let mut sends: Vec<SendRecord> = self
            .store
            .read(session_ref, |tx| tx.open_turn_notes_at(after_tool_use_id))?;
        let at = self.now();
        if sends.is_empty() {
            return Ok(());
        }
        for ordered in sends.iter_mut().filter_map(|send| send.ordered.as_mut()) {
            ordered.turn_note_skipped = Some(Skip {
                reason: reason.to_owned(),
                at,
            });
        }
        self.store.write(session_ref, |tx| {
            for send in &sends {
                tx.put_send(&send.send_id, send)?;
            }
            Ok(())
        })?;
        tracing::info!(target: "runner", session = %session_ref, %after_tool_use_id, %reason,
            notes = sends.len(), "the auth plugin skipped turn notes; they are no longer listed");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn landing(mid: &str, call_key: &str, text: &str, at: u64) -> Landing {
        Landing {
            mid: mid.into(),
            part: 1,
            call_key: call_key.into(),
            rendered: format!("{SEPARATOR}{text}"),
            entry_mid: String::new(),
            entry: String::new(),
            at,
            forms: Some(vec![cortexkit_role_compaction::part::RideForm::TurnSystem]),
        }
    }

    #[test]
    fn a_notes_anchor_is_the_providers_call_id_on_both_hosts() {
        assert_eq!(
            tool_use_id(&landing("msg_a", "msg_a/toolu_1", "x", 1)),
            "toolu_1"
        );
        assert_eq!(tool_use_id(&landing("e1", "toolu_2", "x", 1)), "toolu_2");
    }

    #[test]
    fn notes_are_listed_in_landing_order_whatever_order_they_were_accepted_in() {
        let note = |id: &str, call: &str, at: u64| -> SendRecord {
            serde_json::from_value(json!({
                "send_id": id, "lineage": "main", "fields": {}, "delivery": "turn_system",
                "run_id": "", "delivery_id": "", "state": "accepted", "first": false,
                "accepted_at": 0,
                "ordered": {"modes": ["turn_system"], "sender": "notifier", "dedupe_key": null,
                    "expires_at_ms": null, "landed_as": "turn_system", "template": "reminder",
                    "tool_result": landing("e1", call, &format!("{id} text"), at)},
            }))
            .unwrap()
        };
        // Accepted first, but it waited for a later request before it landed.
        let sends = [note("waited", "toolu_2", 20), note("landed", "toolu_1", 10)];
        let rendered = std::collections::BTreeSet::from(["waited".to_owned(), "landed".to_owned()]);
        assert_eq!(
            listed(&sends, &rendered, true),
            [
                TurnNote {
                    after_tool_use_id: "toolu_1".into(),
                    text: "landed text".into()
                },
                TurnNote {
                    after_tool_use_id: "toolu_2".into(),
                    text: "waited text".into()
                },
            ]
        );
        // A note the request's plan no longer renders (its turn left the view) is not listed.
        let only = std::collections::BTreeSet::from(["waited".to_owned()]);
        assert_eq!(listed(&sends, &only, true).len(), 1);
    }

    /// A model request reads only the notes its plan renders as rides. Notes whose turns
    /// a view has since dropped stay unread, however many the session gathered, and a
    /// request with no plan reads none.
    #[tokio::test]
    async fn a_request_reads_only_the_notes_its_plan_renders() {
        let f = crate::runner::tests::fixture();
        let owner = crate::runner::tests::owner();
        f.call(
            &owner,
            "session.send",
            json!({"prompt": "hello", "send_id": "first"}),
        )
        .await
        .unwrap();
        let key = owner.session_ref().unwrap();
        let session = f.runner.session(&key).unwrap().unwrap();
        f.runner
            .store
            .write(&key, |tx| {
                for n in 0..50 {
                    let id = format!("note-{n}");
                    let send: SendRecord = serde_json::from_value(json!({
                        "send_id": id, "lineage": session.lineage, "fields": {},
                        "delivery": "turn_system", "run_id": "", "delivery_id": "",
                        "state": "accepted", "first": false, "accepted_at": n,
                        "ordered": {"modes": ["turn_system"], "sender": "notifier",
                            "dedupe_key": null, "expires_at_ms": null,
                            "landed_as": "turn_system", "template": "reminder",
                            "tool_result": landing("e1", &format!("toolu_{n}"), &format!("{id} text"), n)},
                    }))
                    .unwrap();
                    tx.put_send(&id, &send)?;
                }
                Ok(())
            })
            .unwrap();
        let mut items = json!([{"item": "entry", "mid": "e1", "parts": [{"id": "1", "rides": [
            {"index": 0, "send_id": "note-49"}, {"index": 1, "send_id": "ride"}]}]}]);
        crate::runner::store::records::take_cost();
        let notes = f
            .runner
            .request_turn_notes(&key, Some(&mut items), None)
            .unwrap();
        let decoded = crate::runner::store::records::take_cost().decoded[0];
        assert_eq!(
            notes,
            [TurnNote {
                after_tool_use_id: "toolu_49".into(),
                text: "note-49 text".into()
            }]
        );
        assert_eq!(decoded, 1, "sends the plan doesn't render were decoded");
        assert_eq!(
            items,
            json!([{"item": "entry", "mid": "e1", "parts": [{"id": "1", "rides": [
                {"index": 1, "send_id": "ride"}]}]}])
        );
        assert!(f
            .runner
            .request_turn_notes(&key, None, None)
            .unwrap()
            .is_empty());
        assert_eq!(crate::runner::store::records::take_cost().decoded[0], 0);
    }

    /// A skip reads the open notes at its call and nothing else: neither the session's other
    /// notes nor the sends that rode a tool result, however many there are.
    #[tokio::test]
    async fn a_skip_reads_only_the_open_notes_at_its_call() {
        let mut steps = Vec::new();
        for others in [5_u64, 500] {
            let f = crate::runner::tests::fixture();
            let owner = crate::runner::tests::owner();
            f.call(
                &owner,
                "session.send",
                json!({"prompt": "hello", "send_id": "first"}),
            )
            .await
            .unwrap();
            let key = owner.session_ref().unwrap();
            let session = f.runner.session(&key).unwrap().unwrap();
            let send = |id: &str, landed_as: &str, call_key: &str, at: u64| -> SendRecord {
                serde_json::from_value(json!({
                    "send_id": id, "lineage": session.lineage, "fields": {},
                    "delivery": landed_as, "run_id": "", "delivery_id": "",
                    "state": "accepted", "first": false, "accepted_at": at,
                    "ordered": {"modes": [landed_as], "sender": "notifier",
                        "dedupe_key": null, "expires_at_ms": null, "landed_as": landed_as,
                        "template": "reminder", "tool_result": landing("e1", call_key, id, at)},
                }))
                .unwrap()
            };
            let mut sends = vec![
                send("with-message", "turn_system", "e1/call/one", 1),
                send("bare", "turn_system_cleared", "call/one", 2),
                send("ride", "tool_result", "e1/call/one", 3),
                send("elsewhere", "turn_system", "e1/one", 4),
            ];
            for n in 0..others {
                sends.push(send(
                    &format!("ride-{n}"),
                    "tool_result",
                    &format!("e1/c{n}"),
                    n,
                ));
                sends.push(send(
                    &format!("note-{n}"),
                    "turn_system",
                    &format!("e1/c{n}"),
                    n,
                ));
            }
            f.runner
                .store
                .write(&key, |tx| {
                    for send in &sends {
                        tx.put_send(&send.send_id, send)?;
                    }
                    Ok(())
                })
                .unwrap();
            // Counted before the skip, while both notes at the call are open.
            let read = f
                .store
                .with_read(|conn| {
                    let mut query = conn.prepare(crate::runner::store::Tx::OPEN_TURN_NOTES_AT)?;
                    let found = query
                        .query_map([key.as_str(), "call/one"], |_| Ok(()))?
                        .count();
                    assert_eq!(found, 2);
                    Ok(query.get_status(rusqlite::StatementStatus::VmStep))
                })
                .unwrap();
            steps.push(read);

            for (round, notes) in [(1, 2), (2, 0)] {
                crate::runner::store::records::take_cost();
                f.runner
                    .record_turn_note_skip(&key, "call/one", "anchor_missing")
                    .await
                    .unwrap();
                let cost = crate::runner::store::records::take_cost();
                assert_eq!(
                    (cost.decoded[0], cost.written[0]),
                    (notes, notes),
                    "skip {round}"
                );
            }
            let after: Vec<SendRecord> = f.runner.store.read(&key, |tx| tx.sends()).unwrap();
            let skipped: Vec<&str> = after
                .iter()
                .filter(|send| {
                    let ordered = send.ordered.as_ref();
                    ordered.is_some_and(|ordered| ordered.turn_note_skipped.is_some())
                })
                .map(|send| send.send_id.as_str())
                .collect();
            assert_eq!(skipped, ["with-message", "bare"]);
        }
        assert_eq!(
            steps[0], steps[1],
            "a longer chat made the lookup read more"
        );
    }

    /// The notes a plan's rides name are each read by the send table's key, not by
    /// walking the session's sends.
    #[tokio::test]
    async fn the_note_lookup_reads_each_named_send_by_its_key() {
        let f = crate::runner::tests::fixture();
        let plan: Vec<String> = f
            .store
            .with_read(|conn| {
                let mut plan = conn.prepare(&format!(
                    "EXPLAIN QUERY PLAN {}",
                    crate::runner::store::Tx::TURN_NOTE_SENDS_AMONG
                ))?;
                let rows = plan.query_map(rusqlite::params!["s", r#"["a","b"]"#], |row| {
                    row.get::<_, String>(3)
                })?;
                rows.collect()
            })
            .unwrap();
        assert!(
            plan.iter().any(|step| step.starts_with("SEARCH s USING")
                && step.ends_with("(session_ref=? AND send_id=?)")),
            "{plan:#?}"
        );
        assert!(
            !plan.iter().any(
                |step| step.starts_with("SCAN s") || step.contains("harness_runner_send_order")
            ),
            "{plan:#?}"
        );
    }

    #[test]
    fn support_counts_only_a_reported_true_answer() {
        let mut support = Support::default();
        assert!(!support.supports(Some("claude-opus-5-5")), "never reported");
        assert!(!support.supports(None), "no model");
        support.models.insert("claude-opus-5-5".into(), true);
        support.models.insert("claude-haiku-4".into(), false);
        assert!(support.supports(Some("claude-opus-5-5")));
        assert!(!support.supports(Some("claude-haiku-4")));
        assert!(!support.supports_current(), "no request named a model yet");
        support.current = Some("claude-opus-5-5".into());
        assert!(support.supports_current());
    }

    #[test]
    fn plan_rides_of_notes_are_taken_out_and_counted_as_rendered() {
        let mut items = json!([
            {"item": "entry", "mid": "msg_a", "parts": [
                {"id": "1", "rides": [{"index": 0, "send_id": "ride"}, {"index": 1, "send_id": "note"}]},
                {"id": "2", "rides": [{"index": 0, "send_id": "other-note"}]}]},
            {"item": "insert"},
        ]);
        let notes = std::collections::BTreeSet::from(["note", "other-note", "gone"]);
        let rendered = take_note_rides(&mut items, &notes);
        assert_eq!(
            rendered,
            std::collections::BTreeSet::from(["note".to_owned(), "other-note".to_owned()])
        );
        assert_eq!(
            items,
            json!([
                {"item": "entry", "mid": "msg_a", "parts": [
                    {"id": "1", "rides": [{"index": 0, "send_id": "ride"}]},
                    {"id": "2"}]},
                {"item": "insert"},
            ])
        );
    }
}
