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
use serde_json::{json, Value};

/// The code a model step is refused with when what the session's signed floor leaves out
/// can't be read: the request would otherwise carry signed reasoning the model provider
/// rejects.
pub const SIGNED_FLOOR_UNAVAILABLE: &str = "signed_floor_unavailable";

/// A session's signed floor, as the store keeps it beside the session record
/// ([`super::store::signed_floor`]). A tool change can advance it; a history rewrite
/// can move its anchor back to the newest surviving assistant entry it already covered.
///
/// It is kept in a table of its own, not in the session record, so a build from before
/// floors, which rewrites session records with only the members it knows, never drops it:
/// a rollback and a roll-forward keep it. A tool change applied while such a build ran is
/// caught by the tools digest kept beside it ([`super::Runner::render_floor`]).
///
/// The floor names the session's newest assistant entry when it was recorded. Signed
/// reasoning is only ever in assistant entries, so that covers exactly the signed parts
/// the newest entry would, and it names an entry every host's mapping holds: a trailing
/// control row (OpenCode 2's idle and compaction rows) is no entry the strip or the
/// compaction provider sees.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Floor {
    /// The stable id of the entry the floor goes through. Signed parts in it and in every
    /// entry before it on the active path are left out of every request; a mid the path
    /// doesn't hold covers nothing, so while the line doesn't hold the floor's entry the
    /// floor strips nothing and exempts nothing from a view's checks, and it applies again
    /// as soon as that entry is back on the line. When an undo or a revert takes this
    /// entry out, the same write moves the floor to the newest surviving assistant entry
    /// at or before `through_ordinal`; with none surviving, the floor stays as it is
    /// ([`settle`]). Settling a history rewrite never deletes the floor.
    pub through_mid: String,
    /// That entry's ordinal when the floor was recorded, for [`settle`].
    pub through_ordinal: u64,
    /// The [`ToolSet::digest`] of the tool set in effect from the floor on.
    pub tools_digest: String,
    /// The rule in effect when the floor was set. Legacy floors cover signed parts only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signed_parts: Option<SignedParts>,
}

impl Floor {
    /// The floor's boundary as the compaction contract names it (`SignedFloor`): the
    /// stable entry id, never the ordinal.
    pub fn contract(&self) -> cortexkit_role_compaction::SignedFloor {
        cortexkit_role_compaction::SignedFloor::new(self.through_mid.clone())
    }

    pub(crate) fn strips(&self, model: Option<&str>) -> bool {
        self.signed_parts
            .as_ref()
            .map_or_else(|| binds(model, None), |rule| *rule != SignedParts::None)
    }

    pub(crate) fn promoted(&self, rules: &ProviderRules) -> Option<Self> {
        self.signed_parts.is_none().then(|| Self {
            signed_parts: Some(rules.signed_parts.clone()),
            ..self.clone()
        })
    }
}

/// Whether a model's route binds signed reasoning to the request prefix, by the view
/// library's defaults for the model (the rules every compaction Setup of this runner
/// declares). An unknown model counts as bound: recording a floor there only ever leaves
/// out more, never sends a signature the provider rejects.
pub fn binds(model: Option<&str>, preserved_reasoning: Option<bool>) -> bool {
    model.is_none_or(|model| {
        crate::neutral::setup::rules(model, preserved_reasoning).signed_parts != SignedParts::None
    })
}

/// The model a session's requests go to now, as far as its record knows: the route of its
/// latest request, else the model its host reported, else the one it was launched with.
fn session_route(session: &super::SessionRecord) -> Option<(&str, &str)> {
    let routed = session
        .change
        .last_request
        .as_ref()
        .and_then(|mark| mark.route.as_deref())
        .and_then(|route| route.split_once('/'));
    routed
        .or_else(|| {
            session
                .host_model
                .as_ref()
                .map(|model| (model.provider.as_str(), model.id.as_str()))
        })
        .or_else(|| {
            session
                .launch
                .model
                .as_ref()
                .map(|model| (model.provider.as_str(), model.id.as_str()))
        })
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
    bound: bool,
) -> bool {
    if !bound {
        return false;
    }
    let Some(definitions) = pending.tool_definitions.as_deref() else {
        return pending.tools_changed;
    };
    definitions_move(session, definitions, bound)
}

pub(super) fn definitions_move(
    session: &super::SessionRecord,
    definitions: &Value,
    bound: bool,
) -> bool {
    if !bound {
        return false;
    }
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
    session: &super::SessionRecord,
    tools_digest: String,
) -> rusqlite::Result<bool> {
    let Some((through_mid, through_ordinal)) = tx.newest_assistant_entry(&session.lineage, None)?
    else {
        return Ok(false);
    };
    record_at(tx, through_mid, through_ordinal, tools_digest)
}

/// A mid-run apply knows the last entry its request carries, including a tool result.
/// A later observation of the request's actual tools must not move that floor backward
/// to the preceding assistant entry.
pub(super) fn record_at(
    tx: &super::store::Tx<'_>,
    through_mid: String,
    through_ordinal: u64,
    tools_digest: String,
) -> rusqlite::Result<bool> {
    if tx
        .signed_floor()?
        .is_some_and(|floor| floor.through_ordinal >= through_ordinal)
    {
        keep_digest(tx, tools_digest)?;
        return Ok(false);
    }
    tx.put_signed_floor(&Floor {
        through_mid,
        through_ordinal,
        tools_digest,
        signed_parts: Some(SignedParts::Bound),
    })?;
    Ok(true)
}

/// Keep the digest stored beside the session's floor, when it has one, that of the tools
/// in effect, `tools_digest`, in `tx`, a write that applies a change of them which moves no
/// floor (a model that doesn't bind signed reasoning, say). Only a tool change no build
/// recorded then leaves the two apart ([`super::Runner::render_floor`]).
pub(crate) fn keep_digest(tx: &super::store::Tx<'_>, tools_digest: String) -> rusqlite::Result<()> {
    match tx.signed_floor()? {
        Some(floor) if floor.tools_digest != tools_digest => tx.put_signed_floor(&Floor {
            tools_digest,
            ..floor
        }),
        _ => Ok(()),
    }
}

/// Keep the session's floor naming an entry `lineage`, the session's history line after
/// this write, holds ([`Floor`]):
/// - When the floor's entry is on the line, nothing changes.
/// - When the line holds entries but not the floor's (an undo or a revert took it out in
///   this write), the floor moves to the newest assistant entry left at or before its
///   ordinal: every entry left there was covered already, so what the floor covers
///   doesn't change.
/// - With no assistant entry left there, the floor stays exactly as it is. A line cut
///   short can get its entries back, and the compaction provider keeps the floor it was
///   told about and builds views on it; a floor that went would leave the two disagreeing
///   about what is signed once the entries returned. While its entry is off the line the
///   floor covers nothing, and it applies again, with no write, once that entry is back.
/// - A line that holds no entry yet is left as it is: its entries are still to come.
pub(crate) fn settle(tx: &super::store::Tx<'_>, lineage: &str) -> rusqlite::Result<()> {
    let Some(floor) = tx.signed_floor()? else {
        return Ok(());
    };
    if tx.entry_ordinal(lineage, &floor.through_mid)?.is_some()
        || !tx.line_holds_entries(lineage)?
    {
        return Ok(());
    }
    match tx.newest_assistant_entry(lineage, Some(floor.through_ordinal))? {
        Some((through_mid, through_ordinal)) => {
            tracing::info!(target: "runner", from = %floor.through_mid, to = %through_mid,
                "the signed floor's entry left the history; the floor now names the newest entry left before it");
            tx.put_signed_floor(&Floor {
                through_mid,
                through_ordinal,
                ..floor
            })
        }
        None => {
            tracing::info!(target: "runner", through = %floor.through_mid,
                "the signed floor's entry left the history with every entry before it; the floor is kept and applies again when its entry returns");
            Ok(())
        }
    }
}

/// The floor a compaction provider is told about, in Setup and in every notice's and
/// ride's conditions (compaction contract W3.5): `floor` while `lineage`, the session's
/// current history line, holds its entry, else none. A floor whose entry is off the line
/// is kept ([`settle`]) and still applies to rendering, where it covers nothing, but is
/// reported absent until its entry is back; then it is reported again. Whether the line
/// holds the entry comes from the runner's entry index, one lookup by id: never from the
/// entries a step or notice happens to hold, which are often only the window after a cut,
/// where a floor before that cut is still on the history.
pub(crate) fn reported(
    tx: &super::store::Tx<'_>,
    lineage: &str,
    floor: Option<Floor>,
) -> rusqlite::Result<Option<Floor>> {
    match floor {
        Some(floor) if tx.entry_ordinal(lineage, &floor.through_mid)?.is_some() => Ok(Some(floor)),
        _ => Ok(None),
    }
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

    /// The set as the store keeps the tools a request offered: each tool's name, triple
    /// digest and whether it was offered deferred. It compares as the set does
    /// ([`Self::from_stored`]); its [`Self::digest`] is not kept.
    pub(crate) fn stored(&self) -> Value {
        Value::Array(
            self.tools
                .iter()
                .map(|(tool, deferred)| json!([tool.name, tool.digest, deferred]))
                .collect(),
        )
    }

    /// The identities and deferred flags [`Self::stored`] kept. Malformed rows are
    /// skipped, and the original triples cannot be reconstructed.
    pub(crate) fn from_stored(stored: &Value) -> Self {
        let tools = stored
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|tool| {
                Some((
                    Identity {
                        name: tool[0].as_str()?.to_owned(),
                        digest: tool[1].as_str()?.to_owned(),
                    },
                    tool[2].as_bool()?,
                ))
            })
            .collect();
        Self {
            tools,
            triples: Vec::new(),
        }
    }

    /// Whether two sets offer the same tools, each deferred or not the same way.
    pub(crate) fn same_offer(&self, other: &Self) -> bool {
        self.tools == other.tools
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

fn covered_seal(encrypted: bool, part: &cortexkit_role_compaction::part::Part) -> bool {
    !part.omitted && (part.seal == Seal::Signed || (encrypted && part.seal == Seal::Encrypted))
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
pub fn drop_edits(entries: &[Entry], mid: &str, edits: &[Edit], encrypted: bool) -> Vec<Edit> {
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
                .filter(|part| covered_seal(encrypted, part))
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

struct CachedDrops {
    key: DropsKey,
    drops: FloorDropMap,
    // Recorded only when the final-turn rule retained a covered part. An append can
    // then let us drop more; it can never make an already-dropped part final again.
    protected_tail: Option<u64>,
}

/// The parts each session's floor leaves out of a request rendered without a view, by
/// session, kept with what they were read from ([`DropsKey`]), and the sessions whose
/// floor this module start has checked against their tools ([`super::Runner::render_floor`]).
/// A restart starts empty and reads both again: the parts depend only on the floor and the
/// entries it covers.
#[derive(Default)]
pub(crate) struct FloorDrops {
    drops: std::sync::Mutex<BTreeMap<String, CachedDrops>>,
    checked: std::sync::Mutex<BTreeSet<String>>,
}

/// By message id, the part ids a request leaves out (the host plan's `drop` form).
pub(crate) type FloorDropMap = std::sync::Arc<BTreeMap<String, Vec<String>>>;

impl super::Runner {
    pub(super) async fn refresh_session_reasoning(&self, session: &super::SessionRecord) {
        if let Some((provider, model)) = session_route(session) {
            self.preserved_reasoning(provider, model).await;
        }
    }

    pub(super) fn session_binds_reasoning(&self, session: &super::SessionRecord) -> bool {
        session_route(session).is_none_or(|(provider, model)| {
            binds(
                Some(model),
                self.cached_preserved_reasoning(provider, model),
            )
        })
    }

    /// The signed floor a request of `session` renders under: the one the store holds, or,
    /// for a run's first request offered a pending change for install (`offered`: OpenCode
    /// 2's plugin confirms an install only once it has rendered that request), the floor
    /// the change records at the session's newest entry when the host confirms it
    /// ([`super::session_change`]'s `commit_change`), so the first request carrying the new
    /// tools already leaves out what that floor will cover.
    ///
    /// The first time this module start renders the session, a floor whose tools digest is
    /// not that of the tools in effect missed a tool change: a build from before floors
    /// applied it, and kept the session record but not the floor up to date. The floor
    /// then moves to the session's newest entry, in one write, before the request.
    /// Otherwise nothing moves, so a deploy costs no session its cache.
    pub(crate) fn render_floor(
        &self,
        session_ref: &str,
        session: &super::SessionRecord,
        offered: Option<u64>,
    ) -> Result<Option<Floor>, super::Refusal> {
        // A host whose requests the runner sees catches a missed change at the wire
        // ([`Self::observe_offered_tools`]), so its plan's digest decides nothing.
        let first = !self
            .floor_drops
            .checked
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains(session_ref)
            && !self
                .host_for(session)
                .is_ok_and(|host| host.observes_offered_tools());
        let stored = if first {
            let digest = offered_tools(session).digest();
            let bound = self.session_binds_reasoning(session);
            let (floor, caught) = self.store.write(session_ref, |tx| {
                let Some(floor) = tx.signed_floor()? else {
                    return Ok((None, false));
                };
                if floor.tools_digest == digest {
                    return Ok((Some(floor), false));
                }
                if !bound || !record(tx, session, digest.clone())? {
                    keep_digest(tx, digest.clone())?;
                    return Ok((tx.signed_floor()?, false));
                }
                Ok((tx.signed_floor()?, true))
            })?;
            if caught {
                tracing::info!(target: "runner", session = %session_ref,
                    through = ?floor.as_ref().map(|floor| &floor.through_mid),
                    "the session's tools changed while a build that keeps no signed floor ran; signed reasoning before now is left out from now on");
            }
            self.floor_drops
                .checked
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .insert(session_ref.to_owned());
            floor
        } else {
            self.store.snapshot(session_ref, |tx| tx.signed_floor())?
        };
        if let Some(model_floor) = self.provisional_reasoning_floor(session_ref, session)? {
            return Ok(stored
                .filter(|floor| floor.through_ordinal >= model_floor.through_ordinal)
                .or(Some(model_floor)));
        }
        let pending = session
            .change
            .pending
            .as_ref()
            .filter(|pending| offered.is_some() && Some(pending.generation) == offered);
        let candidate = self.offered_catalog(session_ref, session, offered)?;
        let bound = self.session_binds_reasoning(session);
        let tools = if let Some(candidate) = candidate {
            if !definitions_move(session, &candidate.tools, bound) {
                return Ok(stored);
            }
            ToolSet::of_plan(&candidate.tools)
        } else if let Some(pending) =
            pending.filter(|pending| change_moves(session, pending, bound))
        {
            match (&pending.tool_definitions, session.launch.no_tools) {
                (Some(definitions), false) => ToolSet::of_plan(definitions),
                _ => offered_tools(session),
            }
        } else {
            return Ok(stored);
        };
        let newest = self.store.snapshot(session_ref, |tx| {
            tx.newest_assistant_entry(&session.lineage, None)
        })?;
        let Some((through_mid, through_ordinal)) = newest else {
            return Ok(stored);
        };
        Ok(Some(Floor {
            through_mid,
            through_ordinal,
            tools_digest: tools.digest(),
            signed_parts: Some(SignedParts::Bound),
        }))
    }

    /// Compare the tools `sent`, a model request a host whose requests the runner sees is
    /// about to send for `session_ref`, offers with those the session's last request
    /// offered, before it goes ([`super::host::Host::observes_offered_tools`]). A set that
    /// moves the floor ([`moves_on_change`]: an addition of only deferred tools that
    /// nothing else in the request names doesn't) records it at the session's newest entry
    /// on a model that binds signed reasoning, in the same write that keeps the new set,
    /// so this request already leaves out what it covers. The session's first request,
    /// after this build first sees it, keeps its set and moves nothing, so a deploy costs
    /// no session its cache; one after a build that kept no set compares against the last
    /// set this build saw, kept beside the floor, and so catches a change made meanwhile.
    pub async fn observe_offered_tools(
        &self,
        session_ref: &str,
        sent: &Value,
    ) -> Result<(), super::Refusal> {
        let offered = ToolSet::of(&sent["tools"]);
        let previous = self
            .store
            .snapshot(session_ref, |tx| tx.offered_tools())?
            .map(|stored| ToolSet::from_stored(&stored));
        if previous
            .as_ref()
            .is_some_and(|previous| previous.same_offer(&offered))
        {
            return Ok(());
        }
        let Some(session) = self.session(session_ref)? else {
            return Ok(());
        };
        let model = sent["model"].as_str();
        let fact = match (session_route(&session), model) {
            (Some((provider, _)), Some(model)) if previous.is_some() => {
                self.preserved_reasoning(provider, model).await
            }
            _ => None,
        };
        let bound = binds(model, fact);
        // Whether anything else the request carries names `name`: its messages, its
        // system text, another tool.
        let referenced = |name: &str| {
            let mut rest = sent.clone();
            if let Some(tools) = rest["tools"].as_array_mut() {
                tools.retain(|tool| tool["name"].as_str() != Some(name));
            }
            rest.to_string().contains(name)
        };
        let moves = previous
            .as_ref()
            .is_some_and(|previous| bound && moves_on_change(previous, &offered, referenced));
        let digest = offered_tools(&session).digest();
        let stored = offered.stored();
        let floor = self.store.write(session_ref, |tx| {
            let floored = moves && record(tx, &session, digest.clone())?;
            tx.put_offered_tools(&stored)?;
            Ok(floored.then(|| tx.signed_floor()).transpose()?.flatten())
        })?;
        if let Some(floor) = floor {
            tracing::info!(target: "runner", session = %session_ref, through = %floor.through_mid,
                "a model request offers other tools than the last one; signed reasoning before it is left out from now on");
        }
        Ok(())
    }

    /// [`reported`] for `floor`, a floor of `session` read for a step, on the session's
    /// current history line.
    pub(crate) fn reported_floor(
        &self,
        session_ref: &str,
        session: &super::SessionRecord,
        floor: Option<Floor>,
    ) -> Result<Option<Floor>, super::Refusal> {
        if floor.is_none() {
            return Ok(None);
        }
        Ok(self
            .store
            .snapshot(session_ref, |tx| reported(tx, &session.lineage, floor))?)
    }

    /// The session's signed floor as the store holds it, for tests.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn stored_floor(&self, session_ref: &str) -> Option<Floor> {
        self.store
            .snapshot(session_ref, |tx| tx.signed_floor())
            .unwrap()
    }

    /// What the session's signed floor leaves out of a request its host renders from its
    /// own messages, with no compaction view: by message id, the ids of the signed parts
    /// at or before the floor, as the view library plans their strip with no view
    /// ([`drop_edits`]). Empty without a floor, or on a route that doesn't bind signed
    /// reasoning. `offered` is as for [`Self::render_floor`].
    ///
    /// The session's entries are read from its host only when the floor or its history
    /// changed since the last read; otherwise the parts read then are answered.
    pub async fn floor_drops(
        &self,
        session_ref: &str,
        offered: Option<u64>,
    ) -> Result<FloorDropMap, super::Refusal> {
        let Some(session) = self.session(session_ref)? else {
            return Ok(Default::default());
        };
        if offered.is_some() {
            self.refresh_session_reasoning(&session).await;
        }
        let Some(floor) = self.render_floor(session_ref, &session, offered)? else {
            return Ok(Default::default());
        };
        if !floor.strips(session_route(&session).map(|(_, model)| model)) {
            return Ok(Default::default());
        }
        let key = DropsKey {
            floor,
            lineage: session.lineage.clone(),
            history_version: session.history_version,
        };
        let latest_ordinal = || {
            self.store.snapshot(session_ref, |tx| {
                Ok(tx
                    .host_entries_between(&session.lineage, 0, i64::MAX as u64, 1)?
                    .first()
                    .map(|entry| entry.ordinal))
            })
        };
        let cached = self
            .floor_drops
            .drops
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session_ref)
            .filter(|cached| cached.key == key)
            .map(|cached| (cached.drops.clone(), cached.protected_tail));
        if let Some((drops, protected_tail)) = cached {
            if protected_tail.is_none() || latest_ordinal()? == protected_tail {
                return Ok(drops);
            }
        }
        let latest = latest_ordinal()?;
        let entries = self
            .indexed_floor_entries(session_ref, &session, &key.floor)
            .await?;
        let drops = drop_edits(
            &entries,
            &key.floor.through_mid,
            &[],
            key.floor.signed_parts.is_some(),
        );
        let candidates = covered(&entries, &key.floor.through_mid)
            .iter()
            .flat_map(|entry| &entry.parts)
            .filter(|part| covered_seal(key.floor.signed_parts.is_some(), part))
            .count();
        let protected_tail = if candidates > drops.len() {
            latest
        } else {
            None
        };
        let drops: FloorDropMap = std::sync::Arc::new(drop_map(&drops));
        // A floor whose entry the history doesn't hold covers nothing now, but the entry
        // can come back by an append that changes neither the line nor its version, and
        // the floor must apply again then: such an answer isn't kept.
        if !entries
            .iter()
            .any(|entry| entry.mid == key.floor.through_mid)
        {
            return Ok(drops);
        }
        self.floor_drops
            .drops
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(
                session_ref.to_owned(),
                CachedDrops {
                    key,
                    drops: drops.clone(),
                    protected_tail,
                },
            );
        Ok(drops)
    }

    /// Read the assistant messages the floor covers and the end of the active path
    /// (which determines whether the final-turn rule protects one of those messages).
    /// Neither the host nor the runner needs to materialize the whole transcript.
    async fn indexed_floor_entries(
        &self,
        session_ref: &str,
        session: &super::SessionRecord,
        floor: &Floor,
    ) -> Result<Vec<Entry>, super::Refusal> {
        const PAGE: usize = 64;
        let Some(through) = self.store.snapshot(session_ref, |tx| {
            tx.entry_ordinal(&session.lineage, &floor.through_mid)
        })?
        else {
            return Ok(Vec::new());
        };
        let mut tail = BTreeMap::new();
        let mut before = i64::MAX as u64;
        // The last entry with parts is protected; when it's a system delivery, the
        // last non-system entry with parts is protected as well.
        'tail: loop {
            let page = self.store.snapshot(session_ref, |tx| {
                tx.host_entries_between(&session.lineage, 0, before, PAGE)
            })?;
            let Some(last) = page.last() else {
                break;
            };
            before = last.ordinal;
            let page: Vec<_> = page.into_iter().map(|row| (row.ordinal, row.mid)).collect();
            for entry in self
                .read_floor_page(session_ref, session, &page)
                .await?
                .into_iter()
                .rev()
            {
                if entry.parts.iter().all(|part| part.omitted) {
                    continue;
                }
                let non_system = entry.role != cortexkit_role_compaction::read::Role::System;
                if tail.is_empty() || non_system {
                    tail.insert(entry.ordinal, entry);
                }
                if non_system {
                    break 'tail;
                }
            }
        }
        let mut before = through.saturating_add(1);
        loop {
            let page = self.store.snapshot(session_ref, |tx| {
                tx.floor_candidates(&session.lineage, before, PAGE)
            })?;
            let Some((last, _)) = page.last() else {
                break;
            };
            before = *last;
            for entry in self.read_floor_page(session_ref, session, &page).await? {
                if entry.mid == floor.through_mid
                    || entry
                        .parts
                        .iter()
                        .any(|part| covered_seal(floor.signed_parts.is_some(), part))
                {
                    tail.entry(entry.ordinal).or_insert(entry);
                }
            }
        }
        Ok(tail.into_values().collect())
    }

    async fn read_floor_page(
        &self,
        session_ref: &str,
        session: &super::SessionRecord,
        newest_first: &[(u64, String)],
    ) -> Result<Vec<Entry>, super::Refusal> {
        let mids: Vec<_> = newest_first
            .iter()
            .rev()
            .map(|(_, mid)| mid.clone())
            .collect();
        let mut rows = self
            .host_messages(session_ref, session, &mids)
            .await
            .map_err(super::Refusal::transient)?;
        let rows: Vec<_> = mids
            .iter()
            .filter_map(|mid| rows.remove(mid))
            .map(std::sync::Arc::new)
            .collect();
        let mut entries = self.map_rows(session_ref, session, &rows, None).await?;
        let ordinals: BTreeMap<_, _> = newest_first
            .iter()
            .map(|(ordinal, mid)| (mid.as_str(), *ordinal))
            .collect();
        entries.retain_mut(|entry| {
            if let Some(ordinal) = ordinals.get(entry.mid.as_str()) {
                entry.ordinal = *ordinal;
                true
            } else {
                false
            }
        });
        Ok(entries)
    }
}
