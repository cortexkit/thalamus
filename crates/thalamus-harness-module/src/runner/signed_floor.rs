//! The signed floor (llm-runner §11.1.1, compaction contract W3.5).
//!
//! On a model that binds signed reasoning to the request prefix (the view library's
//! `signed_parts: bound`: Fable, Mythos, and Opus, Sonnet and Haiku 5.5), Anthropic counts
//! the request's `tools` as part of that prefix. Once the tools a session offers its
//! model change, every signed thinking block written before the change is rejected: the
//! first request after it would be answered 400. So the write that installs a changed
//! tool set also records a floor at the session's newest entry, and every request from
//! then on leaves out the signed parts at or before it.
//!
//! The pieces live here so every host uses the same ones:
//! - [`ToolSet`]: a session's tool set by identity, `(name, description, input schema)`
//!   with the schema compared as RFC 8785 canonical JSON. Order, `tool_choice` and
//!   `cache_control` are not part of it.
//! - [`moves_on_change`]: whether a change from one set to another moves the floor.
//! - [`Floor`]: the floor as the session's record keeps it.
//! - [`drop_edits`]: the view library's own `Drop` edit for each signed part a floor
//!   covers, which every host's render plans through the library. That is the strip the
//!   compaction contract defines for `new_signed: "strip"` (W6.1), reached through the
//!   library's public planning. The edits exist only while a request is planned: they
//!   never enter a stored view, its checksum, a view's acceptance check, or anything sent
//!   to the compaction provider.

use std::collections::{BTreeMap, BTreeSet};

use cortexkit_role_compaction::part::Seal;
use cortexkit_role_compaction::read::Entry;
use cortexkit_role_compaction::rules::{ProviderRules, SignedParts};
use cortexkit_role_compaction::view::{Edit, EditOp};
use cortexkit_role_tool_provider::catalog::composition_digest;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

/// The code a model step is refused with when what the session's signed floor leaves out
/// can't be read: the request would otherwise carry signed reasoning the model provider
/// rejects.
pub const SIGNED_FLOOR_UNAVAILABLE: &str = "signed_floor_unavailable";

/// A session's signed floor, as its record keeps it. It only moves forward: a later floor
/// replaces an earlier one. A session without one renders exactly as it did before floors
/// existed.
///
/// The floor names the session's newest assistant entry when it was recorded. Signed
/// reasoning is only ever in assistant entries, so that covers exactly the signed parts
/// the newest entry would, and it names an entry every host's mapping holds: a trailing
/// control row (OpenCode 2's idle and compaction rows) is no entry the strip or the
/// compaction provider sees.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Floor {
    /// The stable id of the entry the floor goes through. Signed parts in it and in every
    /// entry before it on the active path are left out of every request; a mid the path
    /// doesn't hold covers nothing. When an undo or a revert takes this entry out, the
    /// same write moves the floor to the newest surviving assistant entry at or before
    /// `through_ordinal`, or clears it when none survives ([`settle`]).
    pub through_mid: String,
    /// That entry's ordinal when the floor was recorded, for [`settle`].
    pub through_ordinal: u64,
    /// The [`ToolSet::digest`] of the tool set in effect from the floor on.
    pub tools_digest: String,
}

impl Floor {
    /// The floor's boundary as the compaction contract names it (`SignedFloor`): the
    /// stable entry id, never the ordinal.
    pub fn contract(&self) -> cortexkit_role_compaction::SignedFloor {
        cortexkit_role_compaction::SignedFloor::new(self.through_mid.clone())
    }
}

/// Whether a model's route binds signed reasoning to the request prefix, by the view
/// library's defaults for the model (the rules every compaction Setup of this runner
/// declares). An unknown model counts as bound: recording a floor there only ever leaves
/// out more, never sends a signature the provider rejects.
pub fn binds(model: Option<&str>) -> bool {
    model.is_none_or(|model| {
        cortexkit_compaction_view::rules::defaults(model).signed_parts != SignedParts::None
    })
}

/// The model a session's requests go to now, as far as its record knows: the route of its
/// latest request, else the model its host reported, else the one it was launched with.
fn session_model(session: &super::SessionRecord) -> Option<String> {
    let routed = session
        .change
        .last_request
        .as_ref()
        .and_then(|mark| mark.route.as_deref())
        .and_then(|route| route.split_once('/'))
        .map(|(_, model)| model.to_owned());
    routed
        .or_else(|| session.host_model.as_ref().map(|model| model.id.clone()))
        .or_else(|| session.launch.model.as_ref().map(|model| model.id.clone()))
}

/// The tools a session's model is offered by the plan in effect: the definitions its host
/// was handed ([`super::session_change::HOST_TOOLS`]), none for a session admitted with
/// `tools: []`.
pub(crate) fn offered_tools(session: &super::SessionRecord) -> ToolSet {
    if session.launch.no_tools {
        return ToolSet::default();
    }
    session
        .frozen
        .get(super::session_change::HOST_TOOLS)
        .map(ToolSet::of_plan)
        .unwrap_or_default()
}

/// Whether putting `pending` in effect on `session` moves the session's floor: its route
/// binds signed reasoning and the change changes the tools the model is offered
/// ([`moves_on_change`]). A host handed no definitions (one that doesn't install the
/// plan's tools itself) moves it whenever the change changes the tools at all.
pub(crate) fn change_moves(
    session: &super::SessionRecord,
    pending: &super::session_change::PendingPlan,
) -> bool {
    if !binds(session_model(session).as_deref()) {
        return false;
    }
    let Some(definitions) = pending.tool_definitions.as_deref() else {
        return pending.tools_changed;
    };
    let after = if session.launch.no_tools {
        ToolSet::default()
    } else {
        ToolSet::of_plan(definitions)
    };
    // No plan tool is offered deferred ([`ToolSet::of_plan`]), so nothing is exempt.
    moves_on_change(&offered_tools(session), &after, |_| true)
}

/// Record a floor on `session` at its newest assistant entry ([`Floor`]), in `tx`, the
/// write that installs the change moving it. `tools_digest` is the [`ToolSet::digest`] of
/// the tools in effect from now on. A transcript with no assistant entry has no reasoning
/// to leave out, and records nothing. Answers whether it recorded one.
pub(crate) fn record(
    tx: &super::store::Tx<'_>,
    session: &mut super::SessionRecord,
    tools_digest: String,
) -> rusqlite::Result<bool> {
    let Some((through_mid, through_ordinal)) = tx.newest_assistant_entry(&session.lineage, None)?
    else {
        return Ok(false);
    };
    session.signed_floor = Some(Floor {
        through_mid,
        through_ordinal,
        tools_digest,
    });
    Ok(true)
}

/// Keep the signed floor of `next`, a session record about to be written over `old`, the
/// record the store holds, naming an entry its line holds ([`Floor`]):
/// - When the floor's entry is on the line, nothing changes.
/// - When the write moves a floor the store holds on this line back to one the line no
///   longer holds, the writer read the record before the floor moved: the stored floor
///   stays.
/// - When the line holds entries but not the floor's (an undo or a revert took it out in
///   this write), the floor moves to the newest assistant entry left at or before its
///   ordinal: every entry left there was covered already, so what the floor covers
///   doesn't change. With none left, nothing signed remains to strip, and the floor goes.
/// - A line that holds no entry yet is left as it is: its entries are still to come.
pub(crate) fn settle(
    tx: &super::store::Tx<'_>,
    old: &Value,
    next: &mut Value,
) -> rusqlite::Result<()> {
    let Ok(floor) = serde_json::from_value::<Floor>(next["signed_floor"].clone()) else {
        return Ok(());
    };
    let Some(lineage) = next["lineage"].as_str().map(str::to_owned) else {
        return Ok(());
    };
    let on_line =
        |mid: &str| -> rusqlite::Result<bool> { Ok(tx.entry_ordinal(&lineage, mid)?.is_some()) };
    if on_line(&floor.through_mid)? {
        return Ok(());
    }
    if old["lineage"].as_str() == Some(lineage.as_str()) {
        if let Ok(stored) = serde_json::from_value::<Floor>(old["signed_floor"].clone()) {
            if on_line(&stored.through_mid)? {
                next["signed_floor"] = old["signed_floor"].clone();
                return Ok(());
            }
        }
    }
    if !tx.line_holds_entries(&lineage)? {
        return Ok(());
    }
    match tx.newest_assistant_entry(&lineage, Some(floor.through_ordinal))? {
        Some((through_mid, through_ordinal)) => {
            tracing::info!(target: "runner", from = %floor.through_mid, to = %through_mid,
                "the signed floor's entry left the history; the floor now names the newest entry left before it");
            next["signed_floor"] = serde_json::to_value(Floor {
                through_mid,
                through_ordinal,
                ..floor
            })
            .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
        }
        None => {
            tracing::info!(target: "runner", from = %floor.through_mid,
                "the signed floor's entry left the history with every entry before it; the floor goes");
            if let Some(record) = next.as_object_mut() {
                record.remove("signed_floor");
            }
        }
    }
    Ok(())
}

/// The floor as the view library's checks take it (`rules::Floor`): through the floor's
/// entry, or none. Every check of a view goes through this, so a check can't be given one
/// floor and a render another.
pub fn check_floor(floor: Option<&Floor>) -> cortexkit_compaction_view::rules::Floor<'_> {
    floor.map_or(cortexkit_compaction_view::rules::Floor::none(), |floor| {
        cortexkit_compaction_view::rules::Floor::through(&floor.through_mid)
    })
}

/// Whether provider rules make a request leave out what a floor covers. An unknown
/// `signed_parts` value counts as bound (compaction contract W1.5).
pub fn strips_under(rules: &ProviderRules) -> bool {
    rules.signed_parts != SignedParts::None
}

/// One tool by identity: its canonical `(name, description, input schema)` triple.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Identity {
    name: String,
    /// The triple's own canonical digest: two tools with the same name and different
    /// descriptions or schemas differ here, and two that differ only in key order or
    /// number spelling don't.
    digest: String,
}

/// A tool set as the model is offered it, by identity.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ToolSet {
    /// Each tool's identity, with whether it is offered `defer_loading: true`.
    tools: BTreeMap<Identity, bool>,
    /// The canonical triples, in identity order.
    triples: Vec<Value>,
}

impl ToolSet {
    /// The set of `tools`, an array of tool definitions in the Messages shape (`name`,
    /// `description`, `input_schema`, optional `defer_loading`), as the plan's tool
    /// providers define them and the session's host offers them. Anything else is an
    /// empty set.
    pub fn of(tools: &Value) -> Self {
        let mut set = BTreeMap::new();
        let mut triples = BTreeMap::new();
        for tool in tools.as_array().into_iter().flatten() {
            let triple = json!({
                "name": tool.get("name").cloned().unwrap_or(Value::Null),
                "description": tool.get("description").cloned().unwrap_or(Value::Null),
                "input_schema": tool.get("input_schema").cloned().unwrap_or(Value::Null),
            });
            let identity = Identity {
                name: tool["name"].as_str().unwrap_or_default().to_owned(),
                // Canonicalizing a JSON value can't fail: serde_json holds no non-finite
                // number. An empty digest would still compare consistently.
                digest: composition_digest(&triple).unwrap_or_default(),
            };
            let deferred = tool.get("defer_loading") == Some(&Value::Bool(true));
            // A tool offered twice with one identity is one member of the set; it counts
            // as deferred only when every offer of it is.
            set.entry(identity.clone())
                .and_modify(|all: &mut bool| *all &= deferred)
                .or_insert(deferred);
            triples.insert(identity, triple);
        }
        Self {
            tools: set,
            triples: triples.into_values().collect(),
        }
    }

    /// [`Self::of`] for the plan's tool definitions as a host offers them. None of this
    /// module's hosts offers a plan tool deferred: the OpenCode 2 plugin hands OpenCode
    /// only each tool's description and schema, the Pi extension registers name,
    /// description and parameters, and Claude Code, which defers a tool its MCP server
    /// lists again, names it in a `tool_addition` reference. So a `defer_loading` member
    /// a definition carries is not what the model is offered, and every tool counts as
    /// offered at once: any addition moves the floor.
    pub(crate) fn of_plan(definitions: &Value) -> Self {
        let mut set = Self::of(definitions);
        for deferred in set.tools.values_mut() {
            *deferred = false;
        }
        set
    }

    /// SHA-256 over the canonical JSON (RFC 8785) of the set's triples, in identity order:
    /// the same for every order the tools are offered in.
    pub fn digest(&self) -> String {
        composition_digest(&Value::Array(self.triples.clone())).unwrap_or_default()
    }
}

/// Whether a change of the offered tools from `before` to `after` moves the floor:
/// adding, removing or renaming a tool, or changing its description or schema, does.
/// Reordering alone doesn't. Neither does an addition made only of tools offered
/// `defer_loading: true` whose names nothing else the model is sent mentions:
/// `referenced` answers that for a name.
pub fn moves_on_change(
    before: &ToolSet,
    after: &ToolSet,
    referenced: impl Fn(&str) -> bool,
) -> bool {
    if before.tools.keys().eq(after.tools.keys()) {
        return false;
    }
    if before
        .tools
        .keys()
        .any(|tool| !after.tools.contains_key(tool))
    {
        return true;
    }
    let names: BTreeSet<&str> = before.tools.keys().map(|tool| tool.name.as_str()).collect();
    !after
        .tools
        .iter()
        .filter(|(tool, _)| !before.tools.contains_key(*tool))
        .all(|(tool, deferred)| {
            *deferred && !names.contains(tool.name.as_str()) && !referenced(&tool.name)
        })
}

/// The entries of `entries` a floor through `mid` covers: through the entry `mid` names,
/// none when they don't hold it (a window that starts after the floor's entry). The
/// view library's checks read the same floor the same way (`rules::Floor`).
fn covered<'a>(entries: &'a [Entry], mid: &str) -> &'a [Entry] {
    entries
        .iter()
        .position(|entry| entry.mid == mid)
        .map_or(&[][..], |at| &entries[..=at])
}

/// The view library's `Drop` edit for every signed part of the entries a floor through
/// `mid` covers, in transcript order, to plan after `edits`, the
/// view's own edits over `entries` (none without a view). They are the strip
/// `new_signed: "strip"` makes (compaction contract W6.1): the render plan leaves the part
/// out. Their `since` is 0, as for edits from before any view, so the library never
/// counts them as a later edit to a signed part it keeps.
///
/// A part a view edit already names is left to that edit. Rule PR6 still holds: when
/// leaving out a covered part would take the last part, or the last tool call, out of an
/// entry a request must end on, that entry's parts stay. Rendering a view never fails
/// because of a floor.
pub fn drop_edits(entries: &[Entry], mid: &str, edits: &[Edit]) -> Vec<Edit> {
    let named: BTreeSet<(&str, &str)> = edits
        .iter()
        .filter_map(|edit| match &edit.op {
            EditOp::Drop {
                mid,
                part: Some(part),
            }
            | EditOp::Replace { mid, part, .. } => Some((mid.as_str(), part.as_str())),
            _ => None,
        })
        .collect();
    let mut drops: Vec<Edit> = covered(entries, mid)
        .iter()
        .flat_map(|entry| {
            entry
                .parts
                .iter()
                .filter(|part| part.seal == Seal::Signed)
                .filter(|part| !named.contains(&(entry.mid.as_str(), part.id.as_str())))
                .map(|part| {
                    Edit::new(
                        0,
                        EditOp::Drop {
                            mid: entry.mid.clone(),
                            part: Some(part.id.clone()),
                        },
                    )
                })
        })
        .collect();
    let final_turn = |drops: &[Edit]| {
        let all: Vec<Edit> = edits.iter().chain(drops).cloned().collect();
        cortexkit_compaction_view::render::check_final_turn(entries, &all).is_ok()
    };
    // A view that already breaks PR6 is refused for its own edits, as it always was.
    if drops.is_empty() || !final_turn(&[]) {
        return drops;
    }
    // Only the newest entries are protected, so this keeps the parts of one entry at a
    // time from the newest covered one back, and ends within an entry or two.
    while !drops.is_empty() && !final_turn(&drops) {
        let newest = drop_mid(drops.last().expect("not empty")).to_owned();
        drops.retain(|edit| drop_mid(edit) != newest);
    }
    drops
}

fn drop_mid(edit: &Edit) -> &str {
    match &edit.op {
        EditOp::Drop { mid, .. } => mid,
        _ => "",
    }
}

/// [`drop_edits`] as the host plan's `drop` member takes them: by message id, the part
/// ids each message leaves out, in transcript order.
pub fn drop_map(drops: &[Edit]) -> BTreeMap<String, Vec<String>> {
    let mut map: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for edit in drops {
        if let EditOp::Drop {
            mid,
            part: Some(part),
        } = &edit.op
        {
            map.entry(mid.clone()).or_default().push(part.clone());
        }
    }
    map
}

#[cfg(test)]
#[path = "signed_floor/tests.rs"]
mod tests;

/// What a floor covers that every later read gives the same: the floor, the line of
/// history it was read on and that line's version. Entries at or before a floor never
/// change while these hold, so neither do the parts it leaves out.
#[derive(Clone, Debug, PartialEq, Eq)]
struct DropsKey {
    floor: Floor,
    lineage: String,
    history_version: u64,
}

/// The parts each session's floor leaves out of a request rendered without a view, by
/// session, kept with what they were read from ([`DropsKey`]). A restart starts empty and
/// reads them again, the same: they depend only on the floor and the entries it covers.
#[derive(Default)]
pub(crate) struct FloorDrops(std::sync::Mutex<BTreeMap<String, (DropsKey, FloorDropMap)>>);

/// By message id, the part ids a request leaves out (the host plan's `drop` form).
pub(crate) type FloorDropMap = std::sync::Arc<BTreeMap<String, Vec<String>>>;

impl super::Runner {
    /// The signed floor a request of `session` renders under: the one its record holds,
    /// or, for a run's first request offered a pending change for install (`offered`:
    /// OpenCode 2's plugin confirms an install only once it has rendered that request),
    /// the floor the change records at the session's newest entry when the host confirms
    /// it ([`super::session_change`]'s `commit_change`), so the first request carrying the
    /// new tools already leaves out what that floor will cover.
    pub(crate) fn render_floor(
        &self,
        session_ref: &str,
        session: &super::SessionRecord,
        offered: Option<u64>,
    ) -> Result<Option<Floor>, super::Refusal> {
        let pending = session
            .change
            .pending
            .as_ref()
            .filter(|pending| offered.is_some() && Some(pending.generation) == offered);
        let Some(pending) = pending.filter(|pending| change_moves(session, pending)) else {
            return Ok(session.signed_floor.clone());
        };
        let newest = self.store.snapshot(session_ref, |tx| {
            tx.newest_assistant_entry(&session.lineage, None)
        })?;
        let Some((through_mid, through_ordinal)) = newest else {
            return Ok(session.signed_floor.clone());
        };
        let tools = match (&pending.tool_definitions, session.launch.no_tools) {
            (Some(definitions), false) => ToolSet::of_plan(definitions),
            _ => offered_tools(session),
        };
        Ok(Some(Floor {
            through_mid,
            through_ordinal,
            tools_digest: tools.digest(),
        }))
    }

    /// What the session's signed floor leaves out of a request its host renders from its
    /// own messages, with no compaction view: by message id, the ids of the signed parts
    /// at or before the floor, as the view library plans their strip with no view
    /// ([`drop_edits`]). Empty without a floor, or on a route that doesn't bind signed
    /// reasoning. `offered` is as for [`Self::render_floor`].
    ///
    /// The session's entries are read from its host only when the floor or its history
    /// changed since the last read; otherwise the parts read then are answered.
    pub(crate) async fn floor_drops(
        &self,
        session_ref: &str,
        offered: Option<u64>,
    ) -> Result<FloorDropMap, super::Refusal> {
        let Some(session) = self.session(session_ref)? else {
            return Ok(Default::default());
        };
        let Some(floor) = self.render_floor(session_ref, &session, offered)? else {
            return Ok(Default::default());
        };
        if !binds(session_model(&session).as_deref()) {
            return Ok(Default::default());
        }
        let key = DropsKey {
            floor,
            lineage: session.lineage.clone(),
            history_version: session.history_version,
        };
        if let Some((kept, drops)) = self
            .floor_drops
            .0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session_ref)
        {
            if *kept == key {
                return Ok(drops.clone());
            }
        }
        let Some(rows) = self.host_rows(session_ref, &session, None).await? else {
            return Ok(Default::default());
        };
        let entries = self.map_rows(session_ref, &session, &rows, None).await?;
        let drops = drop_edits(&entries, &key.floor.through_mid, &[]);
        let drops: FloorDropMap = std::sync::Arc::new(drop_map(&drops));
        self.floor_drops
            .0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(session_ref.to_owned(), (key, drops.clone()));
        Ok(drops)
    }
}
