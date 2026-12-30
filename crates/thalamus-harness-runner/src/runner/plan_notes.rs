//! Plan changes as notes (llm-runner `plan_notes`), and the reconcile point every deferred
//! plan change waits for.
//!
//! A change to a session's plan (its system text or tools) rewrites the provider's prompt
//! cache from the top when it applies: everything after the changed bytes is read again at
//! full price. So a change that need not apply at once waits for a run whose first model
//! request rewrites from the history's first message anyway, or whose cache is gone, and
//! applies there. Until then every request keeps the system text and tool list in effect
//! byte for byte. The runner can allow a pending change to apply at a run boundary
//! for these reasons:
//! - the run's first request already differs from the session's previous request at or
//!   before the first history message after the system text and tools
//!   ([`First::rewrites_from`], `compaction_view::render::first_change`);
//! - the request goes to another model or route than the previous one;
//! - a change to effort or thinking mode requires a cache rebuild;
//! - the session's cache has lapsed by the run's first request: its newest touch is older
//!   than the lifetime the route reported ([`reasons::CACHE_LAPSED`]);
//! - the owner asked for `immediately` or flushed the prefix.
//!
//! No age forces an apply: a pending change waits for one of these however long that
//! takes, since applying it anywhere else rewrites a cache that would have held.
//!
//! Undoing or restoring history is not a trigger by itself: an undo of the last turns
//! leaves the first message as it was, so the cache before it still holds.
//!
//! Under the `notes_until_rebuild` policy the model is told of the change meanwhile, in
//! a run's first request when there is new information to convey or lost notes to replay.
//! The note follows the user message that starts the run. It can carry the owner's
//! `system_note`, removals not yet announced, and restorations of still-offered tools
//! previously announced as removed. A new tool is not announced before it is callable.
//! A note is a runner record, never a stored message or a tool-result ride. Later
//! requests list it after the same message with the same
//! bytes, so the provider's cache holds across it, and a module restart lists it as
//! before. It stops being listed when the change applies, or once the host reports its
//! anchor message gone from a request (a view dropped it); the next run's start then
//! places a fresh one.
//!
//! A note needs a system-authority form on the request's route: one that reaches the model
//! as the plan owner's words, not the person's. When the route has none, the model is told
//! nothing meanwhile and the change waits for a reconcile point like any other. Its
//! removals are refused at the per-call gate.
use cortexkit_compaction_view::render::PlanItem;
use cortexkit_role_llm_runner::content_digest::sha256_hex;
use cortexkit_role_llm_runner::plan_notes::{
    tool_addition, tool_moved_to_programs, tool_removal, NOTES_UNTIL_REBUILD,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;

use super::session_change::{ChangeState, PendingPlan};
use super::{Error, Refusal, RunRecord, Runner, SessionRecord};

/// The refusal [`Runner::deliver_plan_note`] answers when the session owes the request a
/// plan note but the runner can't say yet where it goes: no run is recorded for the
/// request yet, or its run's starting message hasn't landed. The host's intake records
/// both shortly after it stores the prompt, so the request is asked again, not sent: sent
/// now, it would go out without the note, and the run's next request would place the note
/// between messages this one already sent.
pub const NOTE_PLACE_UNKNOWN: &str = "plan_note_place_unknown";

/// Who says that a model request is its run's first, where the reconcile point is checked.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RunStart {
    /// The runner's own run state: the request is its run's first unless the run the
    /// runner holds active already made one.
    Runner,
    /// The host, which asks only at a run's start. Pi asks from `before_agent_start`,
    /// which Pi 1.5.0 emits once per run, before the run's first request, and never for a
    /// message joining a running one. The runner may still hold Pi's previous run active
    /// then: it ends that run only once the extension's report of the run's final reply
    /// lands, which Pi doesn't wait for before starting the next run. So the runner's run
    /// state can't tell this start from a later request of that previous run. Antigravity's
    /// host asks once it was handed the run's prompt and before it gives it to the agent,
    /// so no request of the run exists yet either.
    Host,
}

/// Who places the prompt cache markers on a request's route. That decides how far back a
/// difference in a request's history can be and still leave a cached prefix to read
/// (llm-runner §10.2 riding points).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Markers {
    /// Another party places them where the runner can't see (anthropic-auth on a Claude
    /// route through OpenCode 2 or Pi). Only a difference at the first history message is
    /// known to keep no cached history.
    Unseen,
    /// The provider finds a cached prefix by looking back at most
    /// [`LOOKBACK_ENDINGS`] message endings, so a difference further back keeps none.
    Lookback,
}

/// How many message endings a provider without explicit markers looks back for a cached
/// prefix.
pub(crate) const LOOKBACK_ENDINGS: usize = 20;

/// Whether a request whose history first differs from the previous request's as `history`
/// says keeps no cached history on a route whose markers `markers` describes: a riding
/// point for a pending plan change.
pub fn rides(history: &crate::neutral::session::HistoryChange, markers: Markers) -> bool {
    history.from_first
        || match markers {
            Markers::Unseen => false,
            Markers::Lookback => history.items_after >= LOOKBACK_ENDINGS,
        }
}

/// Why a pending change applied when it did, as the log and the `plan_applied` event
/// name it.
pub(crate) mod reasons {
    /// A run starts at or after the first request with a newer view.
    pub const NEXT_VIEW: &str = "next_view";
    /// The new view and plan are rendered together inside the same run.
    pub const MID_RUN_NEXT_VIEW: &str = "mid_run_next_view";
    /// The run's first request already rewrote from the history's first message.
    pub const HISTORY_REWRITTEN: &str = "history_rewritten";
    /// The run's first request changed its history far enough back that no cached
    /// history survives on its route ([`super::rides`]).
    pub const HISTORY_RIDES: &str = "history_rides";
    /// An in-run request's history change keeps no cached history on its route.
    pub const MID_RUN_HISTORY: &str = "mid_run_history";
    /// The host proved the provider's cache was lost between requests of this run.
    pub const MID_RUN_CACHE_EXPIRED: &str = "mid_run_cache_expired";
    /// The request went to another model or route than the session's previous one.
    pub const ROUTE_CHANGED: &str = "route_changed";
    /// A different effort or thinking mode invalidated the cached prefix.
    pub const EFFORT_CHANGED: &str = "effort_change";
    /// The provider request changes priority, including a return to Standard.
    pub const TIER_CHANGED: &str = "tier_change";
    /// The session's cache had lapsed by the run's first request: its newest touch, on
    /// the model serving the session, is older than the lifetime the route reported for
    /// it (`Runner::cache_expired`). An unknown or implicit lifetime never counts.
    pub const CACHE_LAPSED: &str = "cache_lapsed";
    pub const FLUSH: &str = "flush";
    pub const IMMEDIATELY: &str = "immediately";
}

/// The forms a note takes on the wire: both carry the plan owner's authority.
pub mod forms {
    /// An Anthropic Messages `system` message inside `messages`.
    pub const SYSTEM: &str = "system";
    /// An OpenAI Responses `developer` input item.
    pub const DEVELOPER: &str = "developer";
}

/// A run's start found the pending change's reconcile point reached.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reconcile {
    /// One of [`reasons`].
    pub reason: String,
    pub at_ms: u64,
}

/// What a model request renders first after its system text and tools.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", from = "StoredFirst")]
pub enum First {
    /// A request rendered from a compaction view's render plan, named by the digest of
    /// the plan's first item ([`item_digest`]), none when it lists none. Only the digest
    /// is kept: the first item is often a view's inserted summary, hundreds of kilobytes
    /// that the session record would otherwise carry and rewrite on every save, and the
    /// comparisons below need only whether two first items are the same.
    Plan {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        digest: Option<String>,
    },
    /// A session without a compaction provider: its host sends the stored history from
    /// its first message, named here by id.
    Transcript {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        mid: Option<String>,
    },
}

/// A [`First`] as the store holds it. Builds before the digest kept a render plan's first
/// item itself; such a record is read by taking its item's digest, so it compares as the
/// same first item it was. An older build reading a record this build wrote finds no item
/// and takes it for a request before its prompt was stored ([`First::known`]), which is
/// never a reconcile point: a pending change then waits for another trigger.
#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum StoredFirst {
    Plan {
        #[serde(default)]
        digest: Option<String>,
        #[serde(default)]
        item: Option<PlanItem>,
    },
    Transcript {
        #[serde(default)]
        mid: Option<String>,
    },
}

impl From<StoredFirst> for First {
    fn from(stored: StoredFirst) -> Self {
        match stored {
            StoredFirst::Plan { digest, item } => First::Plan {
                digest: digest.or_else(|| item.as_ref().map(item_digest)),
            },
            StoredFirst::Transcript { mid } => First::Transcript { mid },
        }
    }
}

/// SHA-256, hex, of `item`'s JSON with every object's keys sorted, so the same item gives
/// the same digest however its replaced field values were ordered when they were read.
pub(crate) fn item_digest(item: &PlanItem) -> String {
    fn write(value: &Value, out: &mut String) {
        match value {
            Value::Object(map) => {
                let mut keys: Vec<&String> = map.keys().collect();
                keys.sort();
                out.push('{');
                for (index, key) in keys.into_iter().enumerate() {
                    if index > 0 {
                        out.push(',');
                    }
                    out.push_str(&Value::String(key.clone()).to_string());
                    out.push(':');
                    write(&map[key], out);
                }
                out.push('}');
            }
            Value::Array(items) => {
                out.push('[');
                for (index, item) in items.iter().enumerate() {
                    if index > 0 {
                        out.push(',');
                    }
                    write(item, out);
                }
                out.push(']');
            }
            other => out.push_str(&other.to_string()),
        }
    }
    let value = serde_json::to_value(item).expect("a plan item is JSON");
    let mut canonical = String::new();
    write(&value, &mut canonical);
    crate::agent_streams::hash::digest_hex(canonical.as_bytes())
}

impl First {
    /// Whether it names a first item. The Pi host chooses a run's tools and system text
    /// before Pi stores the run's prompt, so on a new session it can find no history yet.
    pub(crate) fn known(&self) -> bool {
        match self {
            First::Plan { digest } => digest.is_some(),
            First::Transcript { mid } => mid.is_some(),
        }
    }

    pub fn of_plan(plan: &crate::neutral::plan::HostPlan) -> Self {
        First::Plan {
            digest: plan.items.first().map(item_digest),
        }
    }

    /// Whether a request starting with `self` differs from one that started with
    /// `before` at or before its first history message. For render plans this is the
    /// view library's `first_change(...).from_first_message()` over the two plans: what
    /// follows the first item cannot move the first difference to item 0, so two one-item
    /// plans answer the same, and for those it is true exactly when the items differ,
    /// which their digests tell. Either side naming no first item says nothing: a model
    /// request always carries at least its prompt, so such a record was taken before the
    /// prompt was stored ([`First::known`]).
    pub(crate) fn rewrites_from(&self, before: &First) -> bool {
        if !self.known() || !before.known() {
            return false;
        }
        match (before, self) {
            (First::Plan { digest: before }, First::Plan { digest: after }) => before != after,
            (First::Transcript { mid: before }, First::Transcript { mid: after }) => {
                before != after
            }
            // A session's compaction provider is fixed for its life, so this is a record
            // from before it was kept: nothing says the first message is the same.
            _ => true,
        }
    }
}

/// The session's latest model request, as the reconcile point looks at it.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct RequestMark {
    /// The provider and model it went to, `provider/model`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub route: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first: Option<First>,
    /// The run it belonged to. A run whose request is already kept here has started its
    /// requests: after a module restart its next request is not taken for its first.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    /// The actual selection used for compaction; kept across runner restarts so
    /// the first resumed request can still recognize an effort change.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selection: Option<RequestSelection>,
    /// The compaction view this request rendered, not a held or refused view.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub view_version: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RequestSelection {
    pub model: cortexkit_role_compaction::setup::ModelRef,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking: Option<super::ThinkingMode>,
}

impl RequestSelection {
    pub(super) fn new(
        harness: &str,
        model: cortexkit_role_compaction::setup::ModelRef,
        thinking: Option<super::ThinkingMode>,
    ) -> Self {
        let thinking = thinking.or_else(|| {
            // Pi's surface request doesn't carry its thinking level; the runner's
            // selection is the source of the level it gave Pi.
            matches!(
                harness,
                crate::runner::host::OPENCODE2 | crate::runner::host::PI
            )
            .then(|| super::ThinkingMode::from_level(model.variant.as_deref()))
        });
        Self { model, thinking }
    }
}

/// A plan note: placed after the user message that started the run it was delivered in,
/// and listed byte for byte on every later request until the change applies.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanNote {
    /// The pending change it tells of.
    pub generation: u64,
    pub run_id: String,
    /// The host's id of the run's starting user message: the note follows it.
    pub after: String,
    /// Its texts in order, including any replayed notes before new changes.
    pub texts: Vec<String>,
    /// One of [`forms`], chosen for the route when it was delivered.
    pub form: String,
    pub route: String,
    pub at_ms: u64,
    /// The host reported a request without the note's anchor message: no longer listed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lost_at_ms: Option<u64>,
}

/// What the delivered notes say about the applied surface. Tool names here are only
/// removals: text can restore a tool still offered, not install an unoffered tool.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NotedSurface {
    /// No digest means an older build delivered a note whose target we cannot recover.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    system: Option<String>,
    removed: Vec<String>,
    /// Non-default removal text actually delivered, keyed by catalog name.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    removal_texts: BTreeMap<String, String>,
}

/// A stored refusal or note can outlive the plan that chose its codemode alias.
/// Extract the alias and check the whole sentence using the contract's formatter.
pub(super) fn is_moved_removal(name: &str, program_name: &str, text: &str) -> bool {
    text.strip_suffix(", not directly.")
        .and_then(|text| text.rsplit_once(" from "))
        .is_some_and(|(_, codemode)| {
            !codemode.is_empty() && tool_moved_to_programs(name, program_name, codemode) == text
        })
}

fn system_digest(text: Option<&str>) -> String {
    text.map_or_else(String::new, |text| sha256_hex(text.as_bytes()))
}

pub(super) fn system_differs(
    change: &ChangeState,
    applied_differs: bool,
    text: Option<&str>,
) -> bool {
    change.noted.as_ref().map_or(applied_differs, |noted| {
        noted
            .system
            .as_ref()
            .is_none_or(|digest| *digest != system_digest(text))
    })
}

pub(super) fn pending_system_differs(change: &ChangeState, pending: &PendingPlan) -> bool {
    system_differs(
        change,
        pending.system_changed,
        pending.system.as_deref().map(String::as_str),
    )
}

/// Older records have the note texts but no remembered surface. The pending plan still
/// identifies its own note's target; superseded notes may no longer have a target to read.
pub(super) fn recover_noted_surface(session: &mut SessionRecord) {
    if session.change.noted.is_some() || session.change.notes.is_empty() {
        return;
    }
    let mut noted = NotedSurface {
        system: Some(system_digest(session.launch.bootstrap.system.as_deref())),
        removed: Vec::new(),
        removal_texts: BTreeMap::new(),
    };
    let pending = session.change.pending.as_ref();
    for note in &session.change.notes {
        if let Some(pending) = pending.filter(|pending| pending.generation == note.generation) {
            if pending
                .system_note
                .as_ref()
                .is_some_and(|text| note.texts.first() == Some(text))
            {
                noted.system = Some(system_digest(pending.system.as_deref().map(String::as_str)));
            }
            for name in &pending.removed {
                if !noted.removed.contains(name) {
                    noted.removed.push(name.clone());
                }
                if let Some(text) = pending
                    .removal_texts
                    .get(name)
                    .filter(|text| note.texts.contains(text))
                {
                    noted.removal_texts.insert(name.clone(), text.clone());
                } else if note.texts.contains(&tool_removal(name)) {
                    noted.removal_texts.remove(name);
                }
            }
        } else {
            let mut texts = note.texts.as_slice();
            if session
                .change
                .refreshes
                .iter()
                .find(|refresh| refresh.generation == note.generation)
                .and_then(|refresh| refresh.system_note.as_ref())
                .is_some_and(|system_note| texts.first() == Some(system_note))
            {
                noted.system = None;
                texts = &texts[1..];
            }
            for text in texts {
                if let Some(name) =
                    session.baseline.tool_names.iter().find(|name| {
                        tool_removal(name) == *text || is_moved_removal(name, name, text)
                    })
                {
                    if !noted.removed.contains(name) {
                        noted.removed.push(name.clone());
                    }
                    if is_moved_removal(name, name, text) {
                        noted.removal_texts.insert(name.clone(), text.clone());
                    } else {
                        noted.removal_texts.remove(name);
                    }
                } else {
                    noted.system = None;
                }
            }
        }
    }
    session.change.noted = Some(noted);
}

/// A note as the host receives it: the message it follows and its texts.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListedNote {
    pub after: String,
    pub texts: Vec<String>,
}

/// A run's prospective first-request note, before the host delivers it. A step takes
/// its preview once; later requests use the delivered, listed note. After a restart
/// a missing preview is normal and never prevents a request. A run cancelled before
/// stepping can leave one inert entry per session, replaced at its next run start.
/// A run whose form produces no note still records a known zero until its first step.
#[derive(Default)]
pub(crate) struct Previews(std::sync::Mutex<std::collections::HashMap<String, Preview>>);

struct Preview {
    run_id: String,
    generation: Option<u64>,
    note: Option<PlanNote>,
}

impl Previews {
    fn record(
        &self,
        session: &str,
        run: Option<&str>,
        generation: Option<u64>,
        note: Option<PlanNote>,
    ) {
        let mut previews = self.0.lock().expect("plan-note previews");
        previews.remove(session);
        if let Some(run_id) = run {
            previews.insert(
                session.to_owned(),
                Preview {
                    run_id: run_id.to_owned(),
                    generation,
                    note,
                },
            );
        }
    }

    pub(super) fn take(&self, session: &str, run: Option<&str>) -> Option<PlanNote> {
        self.0
            .lock()
            .expect("plan-note previews")
            .remove(session)
            .filter(|preview| Some(preview.run_id.as_str()) == run)
            .and_then(|preview| preview.note)
    }

    fn peek(&self, session: &str, run: Option<&str>) -> Option<PlanNote> {
        self.0
            .lock()
            .expect("plan-note previews")
            .get(session)
            .filter(|preview| Some(preview.run_id.as_str()) == run)
            .and_then(|preview| preview.note.clone())
    }

    fn knows(&self, session: &str, run: Option<&str>, generation: Option<u64>) -> bool {
        self.0
            .lock()
            .expect("plan-note previews")
            .get(session)
            .is_some_and(|preview| {
                Some(preview.run_id.as_str()) == run && preview.generation == generation
            })
    }
}

/// The wire protocol a request goes out in, as far as notes care.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Protocol {
    AnthropicMessages,
    OpenAiResponses,
    Other,
}

/// The note form a request to `model` over `protocol` can carry, as OpenCode 2.2.3's own
/// converters send a system message placed after a user message. Anthropic Messages sends
/// it as an in-array `system` message only to models its Claude rule admits (Opus 4.8 and
/// later, any Claude 5 or later); to any other model it appends the text to the user turn,
/// which is the person's authority, not the owner's. OpenAI Responses sends it as a
/// `developer` input item where it stands. OpenAI Chat merges it into the user message
/// before it. `None` where no form carries the owner's authority.
pub fn note_form(protocol: Protocol, model: &str) -> Option<&'static str> {
    match protocol {
        Protocol::AnthropicMessages if takes_system_messages(model) => Some(forms::SYSTEM),
        Protocol::OpenAiResponses => Some(forms::DEVELOPER),
        _ => None,
    }
}

/// OpenCode 2.2.3's rule for an Anthropic model taking mid-conversation system messages:
/// the id names `claude-<family>-<major>[.-<minor>]`, and the model is Opus 4.8 or later,
/// or any family at major 5 or later.
fn takes_system_messages(model: &str) -> bool {
    match claude_version(model) {
        Some((family, 4, minor)) if family == "opus" => minor >= 8,
        Some((_, major, _)) => major >= 5,
        None => false,
    }
}

/// The family, major and minor version a model id names, read as OpenCode 2.2.3 reads
/// it: `claude-` at the start or after `.` or `/`, a lowercase family, `-`, the major,
/// an optional `.` or `-` and one- or two-digit minor, then the end or one of `-:@`.
fn claude_version(model: &str) -> Option<(String, u64, u64)> {
    let id = model.to_lowercase();
    let ends = |rest: &str| rest.is_empty() || matches!(rest.as_bytes()[0], b'-' | b':' | b'@');
    for (start, _) in id.match_indices("claude-") {
        if start > 0 && !matches!(id.as_bytes()[start - 1], b'.' | b'/') {
            continue;
        }
        let rest = &id[start + "claude-".len()..];
        let family = rest.bytes().take_while(u8::is_ascii_lowercase).count();
        if family == 0 || rest.as_bytes().get(family) != Some(&b'-') {
            continue;
        }
        let after = &rest[family + 1..];
        let digits = after.bytes().take_while(u8::is_ascii_digit).count();
        let Ok(major) = after[..digits].parse::<u64>() else {
            continue;
        };
        let tail = &after[digits..];
        if matches!(tail.as_bytes().first(), Some(b'.' | b'-')) {
            let minor = &tail[1..];
            let count = minor.bytes().take_while(u8::is_ascii_digit).count();
            for len in [2, 1].into_iter().filter(|len| *len <= count) {
                if ends(&minor[len..]) {
                    let value = minor[..len].parse().unwrap_or(0);
                    return Some((rest[..family].to_owned(), major, value));
                }
            }
        }
        if ends(tail) {
            return Some((rest[..family].to_owned(), major, 0));
        }
    }
    None
}

/// Why `pending` applies now on a session whose change state is `change`.
pub(crate) fn apply_reason(change: &ChangeState, pending: &PendingPlan) -> String {
    if change.applies_without_reconcile(pending) {
        "no_surface".into()
    } else if pending.policy == cortexkit_role_llm_runner::rungs::IMMEDIATELY {
        reasons::IMMEDIATELY.into()
    } else if change.flush_requested {
        reasons::FLUSH.into()
    } else if let Some(reconcile) = &change.reconcile {
        reconcile.reason.clone()
    } else if pending.reaches_view_point(change.rendered_view_version()) {
        reasons::NEXT_VIEW.into()
    } else {
        // A host restarted on the change for a reason of its own.
        "relaunch".into()
    }
}

/// The refusal field for a refresh's policy and `system_note` before its plan is fetched:
/// a runner without `plan_notes` takes neither the policy nor the member, and a declaring
/// one takes the member only with that policy. Whether the note is required waits for the
/// fetch, which says whether the system text changed.
pub(crate) fn check_refresh_policy(
    request: &cortexkit_role_llm_runner::session_change::RelaunchRefreshRequest,
    groups: &[&str],
) -> Result<(), &'static str> {
    if request.policy == super::session_change::ON_NEXT_VIEW {
        return request
            .system_note
            .is_none()
            .then_some(())
            .ok_or("system_note");
    }
    if !groups.contains(&cortexkit_role_llm_runner::capabilities::PLAN_NOTES) {
        return request.check_policy();
    }
    cortexkit_role_llm_runner::plan_notes::check_refresh(
        &request.policy,
        request.system_note.as_deref(),
        false,
        groups,
    )
}

/// The changes to announce: a system note if needed, new or corrected removals,
/// then restorations of still-offered tools previously announced as removed.
fn note_texts(
    change: &ChangeState,
    pending: &PendingPlan,
    model_name: impl Fn(&str) -> String,
) -> Vec<String> {
    let mut texts = Vec::new();
    if pending_system_differs(change, pending) {
        texts.extend(pending.system_note.clone());
    }
    let removed = change
        .noted
        .as_ref()
        .map_or(&[][..], |noted| noted.removed.as_slice());
    texts.extend(
        pending
            .removed
            .iter()
            .filter(|name| {
                !removed.contains(name)
                    || pending.removal_texts.get(*name)
                        != change
                            .noted
                            .as_ref()
                            .and_then(|noted| noted.removal_texts.get(*name))
            })
            .map(|name| pending.removal_text(name)),
    );
    texts.extend(
        removed
            .iter()
            .filter(|name| !pending.removed.contains(name))
            .map(|name| tool_addition(&model_name(name))),
    );
    texts
}

/// A cut that cannot reconcile may leave later corrections visible without the note
/// they correct. Repeat the suffix in order so the last instruction still wins.
fn unreplayed_loss(change: &ChangeState) -> Option<usize> {
    change.notes.iter().enumerate().position(|(index, note)| {
        note.lost_at_ms.is_some() && !change.replayed_notes.contains(&index)
    })
}

/// The notes a request lists, oldest first: those whose anchor no request lost.
pub(crate) fn listed(change: &ChangeState) -> Vec<ListedNote> {
    change
        .notes
        .iter()
        .filter(|note| note.lost_at_ms.is_none())
        .map(|note| ListedNote {
            after: note.after.clone(),
            texts: note.texts.clone(),
        })
        .collect()
}

impl Runner {
    pub(super) fn take_plan_note_preview(&self, session_ref: &str) -> Option<PlanNote> {
        self.plan_note_preview(session_ref, true)
    }

    pub(super) fn peek_plan_note_preview(&self, session_ref: &str) -> Option<PlanNote> {
        self.plan_note_preview(session_ref, false)
    }

    /// Before the host reports the first request's route and note form, an eligible
    /// pending note has an unknown size, not zero. A recorded no-note preview is a
    /// known zero; requests after the run's first one use only the listed notes.
    pub(super) fn plan_note_count_known(
        &self,
        session_ref: &str,
        change: &ChangeState,
        preview: Option<&PlanNote>,
    ) -> bool {
        let run = self.active_run(session_ref);
        preview.is_some()
            || self.compaction().is_some_and(|compaction| {
                compaction.sessions.plan_note_previews.knows(
                    session_ref,
                    run.as_ref().map(|run| run.run_id.as_str()),
                    change.pending.as_ref().map(|pending| pending.generation),
                )
            })
            || self.pending_note_texts(session_ref, change).is_empty()
    }

    fn plan_note_preview(&self, session_ref: &str, consume: bool) -> Option<PlanNote> {
        let run = self.active_run(session_ref);
        let compaction = self.compaction()?;
        let previews = &compaction.sessions.plan_note_previews;
        let run_id = run.as_ref().map(|run| run.run_id.as_str());
        let preview = if consume {
            previews.take(session_ref, run_id)
        } else {
            previews.peek(session_ref, run_id)
        }?;
        let session = self.session(session_ref).ok().flatten()?;
        self.plan_note_candidate(
            session_ref,
            &session.change,
            Some(&preview.route),
            Some(&preview.form),
        )
        .ok()
        .flatten()
        .filter(|note| note.run_id == preview.run_id)
    }

    /// Whether the session's active run already made a model request: the reconcile
    /// point and notes are settled only at a run's first request.
    fn run_requested(&self, session_ref: &str, change: &ChangeState) -> bool {
        let Some(kept) = change
            .last_request
            .as_ref()
            .and_then(|mark| mark.run_id.as_deref())
        else {
            return false;
        };
        self.active_run(session_ref)
            .is_some_and(|run| run.run_id == kept)
    }

    /// At a run's first model request, before its surface is chosen: a pending change
    /// reaches its reconcile point when the request goes to another route than the
    /// session's previous request, when a change of effort or thinking mode rebuilds
    /// the cache, or when the session's cache has lapsed ([`reasons::CACHE_LAPSED`]).
    /// Any of these is recorded, and the change is then offered with the surface.
    /// `route` is `provider/model`; `form` the note form the route takes ([`note_form`]),
    /// which decides where its notes go. The route is kept for the next run's comparison.
    /// `start` says who knows that this is a run's start ([`RunStart`]). Returns whether
    /// this boundary can also carry catalog discovery, before the surface is chosen.
    pub async fn run_start_reconcile(
        &self,
        session_ref: &str,
        route: Option<&str>,
        form: Option<&str>,
        start: RunStart,
    ) -> Result<bool, Refusal> {
        self.run_start_reconcile_with_thinking_mode(session_ref, route, form, start, None)
            .await
    }

    /// A host that knows its request's actual thinking mode passes it before choosing
    /// the run's surface. An omitted mode uses the host's selection where possible.
    pub async fn run_start_reconcile_with_thinking_mode(
        &self,
        session_ref: &str,
        route: Option<&str>,
        form: Option<&str>,
        start: RunStart,
        thinking: Option<super::ThinkingMode>,
    ) -> Result<bool, Refusal> {
        let mut guard = Some(self.lock(session_ref).await);
        let Some(session) = self.session(session_ref)? else {
            return Ok(false);
        };
        if start == RunStart::Host || !self.run_requested(session_ref, &session.change) {
            self.freeze_request_serving_facts(
                session_ref,
                &mut guard,
                &session,
                route.and_then(|route| route.split_once('/')),
                start,
            )
            .await?;
        }
        let Some(mut session) = self.session(session_ref)? else {
            return Ok(false);
        };
        if self.model_plan_waits(session_ref, &session) {
            return Ok(false);
        }
        let previous = session
            .change
            .last_request
            .as_ref()
            .and_then(|mark| mark.route.as_deref());
        let binds = match route
            .filter(|_| previous.is_some() && previous != route)
            .and_then(|route| route.split_once('/'))
        {
            // Run-start reconciliation already shared the route's catalog
            // attempt with media limits; don't read it again for the floor.
            Some((provider, model)) => super::signed_floor::binds(
                Some(model),
                self.cached_preserved_reasoning(provider, model),
            ),
            None => false,
        };
        let requested =
            start == RunStart::Runner && self.run_requested(session_ref, &session.change);
        let discovers = !requested && self.discovers_tools(&session);
        if discovers
            && self
                .store
                .snapshot(session_ref, |tx| tx.has_tool_catalog_candidate())?
        {
            // A previous run never confirmed its offer. It can't install on this run.
            self.store
                .write(session_ref, |tx| tx.clear_tool_catalog_candidate())?;
        }
        let now = self.now();
        let forced = session.change.flush_requested
            || session.change.pending.as_ref().is_some_and(|pending| {
                pending.policy == cortexkit_role_llm_runner::rungs::IMMEDIATELY
                    && !session.change.applies_without_reconcile(pending)
            });
        if !requested
            && session
                .change
                .pending
                .as_ref()
                .is_some_and(|pending| pending.surfaces().is_empty())
        {
            let generation = session
                .change
                .pending
                .as_ref()
                .map(|pending| pending.generation);
            self.apply_no_surface_at_start(
                session_ref,
                generation,
                self.active_run_id(session_ref),
            )
            .await?;
            session = self
                .session(session_ref)?
                .ok_or_else(|| Refusal::invalid("session_id"))?;
        }
        let before = session.change.clone();
        let previous = session
            .change
            .last_request
            .as_ref()
            .and_then(|mark| mark.route.clone());
        let route_changed = previous.is_some() && route.is_some() && previous.as_deref() != route;
        let selection_rebuild = if !requested && !route_changed {
            self.selection_rebuild_at_start(session_ref, &session, start, thinking)?
        } else {
            None
        };
        let reason = match &session.change.pending {
            Some(pending)
                if session.change.reconcile.is_none()
                    && pending.reaches_view_point(session.change.rendered_view_version()) =>
            {
                Some(reasons::NEXT_VIEW)
            }
            Some(pending)
                if !requested
                    && pending.policy != cortexkit_role_llm_runner::rungs::IMMEDIATELY
                    && session.change.reconcile.is_none() =>
            {
                if route_changed {
                    Some(reasons::ROUTE_CHANGED)
                } else if selection_rebuild.is_some() {
                    selection_rebuild
                } else if self.cache_expired(session_ref, now) {
                    Some(reasons::CACHE_LAPSED)
                } else {
                    None
                }
            }
            _ => None,
        };
        if let Some(reason) = reason {
            tracing::info!(target: "runner", session = %session_ref, %reason, ?previous, ?route,
                "a run's start reached the pending plan change's reconcile point");
            session.change.reconcile = Some(Reconcile {
                reason: reason.into(),
                at_ms: now,
            });
        }
        if let Some(route) = route {
            session
                .change
                .last_request
                .get_or_insert_with(Default::default)
                .route = Some(route.to_owned());
        }
        // A switch to another model or route rewrites the prompt anyway, so a model that
        // binds signed reasoning to the prefix starts it with a floor at the newest entry
        // (llm-runner §11.1.1). That also retires reasoning from before a tool change this
        // build never saw. The route only counts as switched against one a request of this
        // session went to before, so a restart or a deploy never moves the floor.
        let switched = route_changed && binds;
        let standalone_flush =
            discovers && session.change.flush_requested && session.change.pending.is_none();
        if standalone_flush {
            session.change.flush_requested = false;
        }
        if session.change != before {
            let digest = super::signed_floor::offered_tools(&session).digest();
            let floored = self.store.write(session_ref, |tx| {
                let floored = switched && super::signed_floor::record(tx, &session, digest)?;
                if standalone_flush {
                    tx.drop_system_prefix()?;
                }
                tx.put_session(&session, now)?;
                Ok(floored.then(|| tx.signed_floor()).transpose()?.flatten())
            })?;
            if let Some(floor) = floored {
                tracing::info!(target: "runner", session = %session_ref, ?previous, ?route,
                    through = %floor.through_mid,
                    "a run went to another model that binds signed reasoning; signed reasoning before it is left out from now on");
            }
        }
        if let Some(compaction) = self.compaction() {
            let note = session.compaction.as_ref().and_then(|_| {
                self.plan_note_candidate(session_ref, &session.change, route, form)
                    .ok()
                    .flatten()
            });
            let run = session
                .compaction
                .as_ref()
                .and_then(|_| self.active_run(session_ref));
            compaction.sessions.plan_note_previews.record(
                session_ref,
                run.as_ref().map(|run| run.run_id.as_str()),
                session
                    .change
                    .pending
                    .as_ref()
                    .map(|pending| pending.generation),
                note,
            );
        }
        if discovers && reason.is_some() {
            self.queue_tool_discovery(session_ref);
        }
        Ok(discovers && (forced || route_changed || selection_rebuild.is_some()))
    }

    pub(super) fn selection_rebuild_at_start(
        &self,
        session_ref: &str,
        session: &super::SessionRecord,
        start: RunStart,
        thinking: Option<super::ThinkingMode>,
    ) -> Result<Option<&'static str>, Refusal> {
        use cortexkit_role_compaction::ride::RideCause;
        let Some(previous) = session
            .change
            .last_request
            .as_ref()
            .and_then(|mark| mark.selection.as_ref())
        else {
            return Ok(None);
        };
        // Pi may still have the previous run active as the host starts its next.
        // Use the selection and fact from the new run whose prompt Pi already holds.
        let starting = if start == RunStart::Host {
            self.starting_run(session_ref)?
        } else {
            None
        };
        let run = match starting {
            Some(id) => self
                .store
                .snapshot(session_ref, |tx| tx.run::<RunRecord>(&id))?,
            None => self.request_run(session_ref, session)?,
        };
        let model = match run.as_ref().and_then(|run| run.model.as_ref()) {
            Some(model) => {
                let mut reference = cortexkit_role_compaction::setup::ModelRef::new(
                    self.served_provider(&model.provider),
                    &model.model,
                );
                reference.variant.clone_from(&model.variant);
                Some(reference)
            }
            None => self.request_model(session_ref, session)?,
        };
        let Some(mut model) = model else {
            return Ok(None);
        };
        if let Some(run) = &run {
            model.service_tier = run
                .applied_tier
                .and_then(|tier| super::service_tier::provider_value(tier, &model.provider))
                .map(str::to_owned);
        }
        let next = RequestSelection::new(&session.harness, model, thinking);
        Ok(
            match crate::neutral::rides::selection_change(
                &previous.model,
                &next.model,
                previous.thinking.zip(next.thinking),
                run.and_then(|run| run.effort_change_cache),
            ) {
                Some(RideCause::EffortChange) => Some(reasons::EFFORT_CHANGED),
                Some(RideCause::TierChange) => Some(reasons::TIER_CHANGED),
                _ => None,
            },
        )
    }

    /// At a run's first model request, once the history it renders is known: a pending
    /// change that hasn't reached its reconcile point does now when the request differs
    /// from the session's previous one at or before its first history message, or when
    /// `rides` says it differs far enough back that its route keeps no cached history
    /// ([`rides`]). The latter meets the notes and history rungs, but not the system
    /// or prefix rungs: the cached system text and tools before the history still hold. Returns
    /// whether the caller should reconsider the surface for an owner change or catalog
    /// discovery at this point.
    /// `start` says who knows that this is a run's start ([`RunStart`]).
    pub async fn reconcile_on_first_change(
        &self,
        session_ref: &str,
        first: &First,
        start: RunStart,
        rides: bool,
    ) -> Result<bool, Refusal> {
        self.reconcile_on_first_render(session_ref, first, start, rides, None)
            .await
    }

    /// As at a history rewrite, a run's first request can offer a pending change
    /// before the newly planned view is handed over to the host.
    pub async fn reconcile_on_first_render(
        &self,
        session_ref: &str,
        first: &First,
        start: RunStart,
        rides: bool,
        view_version: Option<u64>,
    ) -> Result<bool, Refusal> {
        let _guard = self.lock(session_ref).await;
        let Some(mut session) = self.session(session_ref)? else {
            return Ok(false);
        };
        if self.model_plan_waits(session_ref, &session) {
            return Ok(false);
        }
        let previous = session
            .change
            .last_request
            .as_ref()
            .and_then(|mark| mark.first.as_ref());
        let rewritten = previous.is_some_and(|previous| first.rewrites_from(previous));
        let next_view = session.change.pending.as_ref().is_some_and(|pending| {
            pending.reaches_view_point(view_version)
                || pending.reaches_view_point(session.change.rendered_view_version())
        });
        if !next_view
            && ((start == RunStart::Runner && self.run_requested(session_ref, &session.change))
                || !(rewritten || rides))
        {
            return Ok(false);
        }
        let discovers = self.discovers_tools(&session);
        let Some(pending) = &session.change.pending else {
            return Ok(discovers);
        };
        if pending.policy == cortexkit_role_llm_runner::rungs::IMMEDIATELY
            || session.change.reconcile.is_some()
            || (!rewritten
                && !next_view
                && pending.policy != NOTES_UNTIL_REBUILD
                && pending.policy != cortexkit_role_llm_runner::rungs::ON_HISTORY_REBUILD
                && pending.policy != super::session_change::ON_NEXT_VIEW)
        {
            return Ok(discovers);
        }
        let now = self.now();
        let reason = if next_view {
            reasons::NEXT_VIEW
        } else if rewritten {
            reasons::HISTORY_REWRITTEN
        } else {
            reasons::HISTORY_RIDES
        };
        tracing::info!(target: "runner", session = %session_ref, generation = pending.generation,
            %reason, "a run's first request reached the pending plan change's reconcile point");
        session.change.reconcile = Some(Reconcile {
            reason: reason.into(),
            at_ms: now,
        });
        self.store
            .write(session_ref, |tx| tx.put_session(&session, now))?;
        if discovers {
            self.queue_tool_discovery(session_ref);
        }
        Ok(true)
    }

    /// Keep what a model request rendered first, and its run, for the next run's
    /// comparison. Writes only when either differs from what is kept.
    pub async fn record_request_first(
        &self,
        session_ref: &str,
        first: First,
    ) -> Result<(), Refusal> {
        self.record_request_render(session_ref, Some(first), None)
            .await
    }

    /// Keep a rendered request's view alongside its first history item. Hosts that
    /// only predict the first item do not write a view version.
    pub async fn record_request_render(
        &self,
        session_ref: &str,
        first: Option<First>,
        view_version: Option<u64>,
    ) -> Result<(), Refusal> {
        let _guard = self.lock(session_ref).await;
        let Some(mut session) = self.session(session_ref)? else {
            return Ok(());
        };
        // A first item not known yet is never kept: it would make the next run's request
        // look like a rewrite of the history.
        let first = first.filter(First::known);
        if first.is_none() && view_version.is_none() {
            return Ok(());
        }
        // A plugin's view acknowledgement doesn't identify a run. Its first-item
        // mark was already handled when the step was answered.
        let run_id = first
            .as_ref()
            .and_then(|_| self.active_run(session_ref).map(|run| run.run_id));
        let mark = session
            .change
            .last_request
            .get_or_insert_with(Default::default);
        if first
            .as_ref()
            .is_none_or(|first| mark.first.as_ref() == Some(first))
            && view_version <= mark.view_version
            && (run_id.is_none() || mark.run_id == run_id)
        {
            return Ok(());
        }
        if first.is_some() {
            mark.first = first;
        }
        if view_version > mark.view_version {
            mark.view_version = view_version;
        }
        if run_id.is_some() {
            mark.run_id = run_id;
        }
        let now = self.now();
        self.store
            .write(session_ref, |tx| tx.put_session(&session, now))?;
        Ok(())
    }

    /// Ask the rendering host to acknowledge a view the session hasn't recorded yet.
    pub fn needs_view_ack(&self, session_ref: &str, version: u64) -> Result<bool, Refusal> {
        Ok(self.store.snapshot(session_ref, |tx| {
            Ok(tx
                .session_projection::<(Option<u64>, serde::de::IgnoredAny)>(&[
                    "$.change.last_request.view_version",
                    "$.harness",
                ])?
                .is_some_and(|(rendered, _)| Some(version) > rendered))
        })?)
    }

    /// What a session without a compaction provider renders first: its stored history
    /// from the first message of its current lineage.
    pub fn transcript_first(&self, session_ref: &str) -> Result<First, Refusal> {
        let Some(session) = self.session(session_ref)? else {
            return Ok(First::Transcript { mid: None });
        };
        let mid = self
            .store
            .read(session_ref, |tx| tx.entry_mid(&session.lineage, 1))?;
        Ok(First::Transcript { mid })
    }

    /// What the session's next model request renders first, without riding: for a host
    /// that settles a run's surface before its first request is planned.
    pub async fn predicted_first(&self, session_ref: &str) -> Result<First, Refusal> {
        match self.next_render(session_ref).await? {
            Some(next) => Ok(First::of_plan(&next.plan)),
            None => self.transcript_first(session_ref),
        }
    }

    /// [`Self::reconcile_on_first_render`] for a host that must know its run's surface before
    /// the run's first request exists, so the request is foretold from the view it will
    /// render. A view that only a ride before the request brings isn't foreseen: a change
    /// waiting for it then goes on waiting. `markers` says who places the route's prompt
    /// cache markers.
    pub async fn reconcile_on_predicted_render(
        &self,
        session_ref: &str,
        start: RunStart,
        markers: Markers,
    ) -> Result<bool, Refusal> {
        let Some(next) = self.next_render(session_ref).await? else {
            let first = self.transcript_first(session_ref)?;
            return self
                .reconcile_on_first_change(session_ref, &first, start, false)
                .await;
        };
        self.reconcile_on_first_render(
            session_ref,
            &First::of_plan(&next.plan),
            start,
            next.history
                .as_ref()
                .is_some_and(|history| rides(history, markers)),
            next.view_version,
        )
        .await
    }

    /// At a run's first model request that doesn't apply the pending change: under
    /// `notes_until_rebuild`, a note telling of it follows the run's starting user message,
    /// unless a note for this change is still placed from an earlier run. `form` is the
    /// route's note form: without one no note goes out. A change needing a system note
    /// can apply at this run's start if it does not drop notes that already went out.
    /// A note owed while the request's run or its starting message isn't recorded yet is
    /// refused with [`NOTE_PLACE_UNKNOWN`]: the request must not go out without it.
    pub async fn deliver_plan_note(
        &self,
        session_ref: &str,
        route: Option<&str>,
        form: Option<&str>,
    ) -> Result<(), Refusal> {
        let _guard = self.lock(session_ref).await;
        let Some(mut session) = self.session(session_ref)? else {
            return Ok(());
        };
        recover_noted_surface(&mut session);
        let note = self.plan_note_candidate(session_ref, &session.change, route, form);
        if let Some(compaction) = self.compaction() {
            compaction
                .sessions
                .plan_note_previews
                .record(session_ref, None, None, None);
        }
        let note = match note {
            Ok(Some(note)) => note,
            Ok(None) => return Ok(()),
            Err(run_id) => {
                tracing::info!(target: "runner", session = %session_ref, run = ?run_id,
                    "a run's first request waits: it owes a plan note, and the runner hasn't recorded its run's starting message yet");
                return Err(Refusal::new(
                    NOTE_PLACE_UNKNOWN,
                    "the request owes a plan note whose run's starting message isn't recorded yet; ask again",
                    Some(json!({"run_id": run_id})),
                ));
            }
        };
        let generation = note.generation;
        let run_id = note.run_id.clone();
        let after = note.after.clone();
        let form = note.form.clone();
        let now = note.at_ms;
        let change = &mut session.change;
        let pending = change.pending.as_ref().expect("note requires pending plan");
        let updates_system =
            pending.system_note.is_some() && pending_system_differs(change, pending);
        let noted = change.noted.get_or_insert_with(|| NotedSurface {
            system: Some(system_digest(session.launch.bootstrap.system.as_deref())),
            removed: Vec::new(),
            removal_texts: BTreeMap::new(),
        });
        if updates_system {
            noted.system = Some(system_digest(pending.system.as_deref().map(String::as_str)));
        }
        noted.removed.clone_from(&pending.removed);
        noted.removal_texts.clone_from(&pending.removal_texts);
        if let Some(index) = unreplayed_loss(change) {
            change.replayed_notes.extend(
                change
                    .notes
                    .iter()
                    .enumerate()
                    .skip(index)
                    .filter(|(_, note)| note.lost_at_ms.is_some())
                    .map(|(index, _)| index),
            );
        }
        session.change.notes.push(note);
        self.store.write(session_ref, |tx| {
            tx.put_session(&session, now)?;
            tx.event(
                json!({"event": "plan_note_delivered", "generation": generation,
                "run_id": run_id, "after": after, "form": form}),
            );
            Ok(())
        })?;
        // Note text is the owner's plan text: never logged.
        tracing::info!(target: "runner", session = %session_ref, generation, run = %run_id,
            %form, "delivered a plan note after the run's starting message");
        Ok(())
    }

    /// The same read-only eligibility and text selection for delivery and its sizing
    /// preview. A refresh during a run waits: only the next run's first request can
    /// deliver it, because `run_requested` excludes a run that already sent a request.
    fn plan_note_candidate(
        &self,
        session_ref: &str,
        change: &ChangeState,
        route: Option<&str>,
        form: Option<&str>,
    ) -> Result<Option<PlanNote>, Option<String>> {
        let texts = self.pending_note_texts(session_ref, change);
        let (Some(form), false) = (form, texts.is_empty()) else {
            return Ok(None);
        };
        // A note is owed. Without the request's run, or its starting message, there is no
        // place for it yet: the caller hears so (the run's id, when one is recorded), and
        // never takes it for "no note".
        let run = self.active_run(session_ref).ok_or(None)?;
        let after = run.start_message.ok_or_else(|| Some(run.run_id.clone()))?;
        Ok(Some(PlanNote {
            generation: change
                .pending
                .as_ref()
                .expect("note text requires a pending change")
                .generation,
            run_id: run.run_id,
            after,
            texts,
            form: form.to_owned(),
            route: route.unwrap_or_default().to_owned(),
            at_ms: self.now(),
            lost_at_ms: None,
        }))
    }

    pub(super) fn pending_note_texts(
        &self,
        session_ref: &str,
        change: &ChangeState,
    ) -> Vec<String> {
        let Some(pending) = change.pending.as_ref() else {
            return Vec::new();
        };
        if pending.policy != NOTES_UNTIL_REBUILD
            || change.flush_requested
            || change.reconcile.is_some()
            || self.run_requested(session_ref, change)
            || (self.takes_mid_run_model()
                && self
                    .session(session_ref)
                    .ok()
                    .flatten()
                    .is_some_and(|session| self.model_plan_waits(session_ref, &session)))
        {
            return Vec::new();
        }
        let mut texts = Vec::new();
        if let Some(start) = unreplayed_loss(change) {
            texts.extend(
                change.notes[start..]
                    .iter()
                    .enumerate()
                    .filter(|(offset, _)| !change.replayed_notes.contains(&(start + offset)))
                    .flat_map(|(_, note)| note.texts.iter().cloned()),
            );
        }
        if change.noted.is_some()
            || !change
                .notes
                .iter()
                .any(|note| note.generation == pending.generation)
        {
            let session = self.session(session_ref).ok().flatten();
            let names = session
                .as_ref()
                .map(super::model_names::ModelNames::for_session)
                .unwrap_or_default();
            texts.extend(note_texts(change, pending, |name| {
                let name = names.model_name(name);
                session.as_ref().map_or_else(
                    || name.to_owned(),
                    |session| self.host_tool_name(session, name).into_owned(),
                )
            }));
        }
        texts
    }

    /// Puts the notes a model request lists in its answer, `plan_notes`: none on a
    /// request that applies the pending change (`install`), whose surface carries it.
    pub fn answer_plan_notes(&self, session_ref: &str, answer: &mut Value) -> Result<(), Error> {
        let notes = if answer["install"] == true {
            Vec::new()
        } else {
            self.session(session_ref)
                .map_err(|refusal| refusal.message)?
                .map(|session| listed(&session.change))
                .unwrap_or_default()
        };
        answer["plan_notes"] = serde_json::to_value(notes)?;
        Ok(())
    }

    /// The host rendered a request without the anchor message of the notes placed after
    /// `after` (a view dropped it): they are no longer listed, and the next run's start
    /// places a fresh note while the change still waits.
    pub async fn plan_notes_lost(&self, session_ref: &str, after: &[String]) {
        if after.is_empty() {
            return;
        }
        let _guard = self.lock(session_ref).await;
        let Ok(Some(mut session)) = self.session(session_ref) else {
            return;
        };
        let now = self.now();
        let mut lost = 0;
        for note in &mut session.change.notes {
            if note.lost_at_ms.is_none() && after.contains(&note.after) {
                note.lost_at_ms = Some(now);
                lost += 1;
            }
        }
        if lost == 0 {
            return;
        }
        if let Err(error) = self
            .store
            .write(session_ref, |tx| tx.put_session(&session, now))
        {
            tracing::warn!(target: "runner", session = %session_ref, %error,
                "a lost plan note could not be recorded");
            return;
        }
        tracing::info!(target: "runner", session = %session_ref, lost,
            "a request no longer renders a plan note's anchor; the next run places a fresh note");
    }

    /// Whether the session's next model request is its active run's first: no request of
    /// that run has been kept for the reconcile point yet. True too while no run is
    /// active.
    pub fn run_first_request(&self, session_ref: &str) -> Result<bool, Refusal> {
        let Some(session) = self.session(session_ref)? else {
            return Ok(false);
        };
        Ok(!self.run_requested(session_ref, &session.change))
    }

    /// The active run's starting message, by the host's id: `None` while no run is
    /// active or its prompt hasn't landed yet.
    pub fn active_run_start(&self, session_ref: &str) -> Option<String> {
        self.active_run(session_ref)?.start_message
    }

    /// Whether message `mid` went into the active run as one of its steps.
    pub fn joined_active_run(&self, session_ref: &str, mid: &str) -> bool {
        let Some(run) = self.active_run(session_ref) else {
            return false;
        };
        let owner = self.store.read(session_ref, |tx| tx.mid_owner(mid));
        run.start_message.is_some_and(|start| start != mid)
            && matches!(owner, Ok(Some((owner, _))) if owner == run.run_id)
    }

    /// The plan-note form of a request to `model` on a host whose auth plugin places the
    /// notes (Pi): the one the plugin reported it places for that model
    /// (`turn_notes::Support::plan_note_form`), or `None`.
    pub fn reported_plan_note_form(
        &self,
        session_ref: &str,
        model: Option<&str>,
    ) -> Option<&'static str> {
        self.session(session_ref)
            .ok()
            .flatten()
            .and_then(|session| session.turn_notes.plan_note_form(model))
    }

    /// Whether the session's next run's first request owes a plan note on a route whose
    /// note form is `form`: a change waits under `notes_until_rebuild` and no note for it is
    /// placed yet. Read before the run's first request is kept (`record_request_first`),
    /// which ends the owing for that run.
    pub fn owes_plan_note(&self, session_ref: &str, form: Option<&str>) -> bool {
        form.is_some()
            && self
                .session(session_ref)
                .ok()
                .flatten()
                .is_some_and(|session| {
                    !self
                        .pending_note_texts(session_ref, &session.change)
                        .is_empty()
                })
    }

    /// The plan notes the session's model requests list now, oldest first.
    pub fn listed_plan_notes(&self, session_ref: &str) -> Result<Vec<ListedNote>, Refusal> {
        Ok(self
            .session(session_ref)?
            .map(|session| listed(&session.change))
            .unwrap_or_default())
    }

    /// The run the runner holds active for the session, if any.
    fn active_run(&self, session_ref: &str) -> Option<RunRecord> {
        self.store
            .read(session_ref, |tx| {
                Ok(tx
                    .live_runs::<RunRecord>()?
                    .into_iter()
                    .rev()
                    .find(|run| run.state == "active"))
            })
            .ok()
            .flatten()
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod preview_tests {
    use super::{PlanNote, Previews};

    #[test]
    fn previews_belong_to_one_session_and_run_and_are_taken_once() {
        let previews = Previews::default();
        let note = |run: &str| PlanNote {
            generation: 2,
            run_id: run.into(),
            after: "user".into(),
            texts: vec!["note".into()],
            form: "system".into(),
            route: "anthropic/claude-opus-5".into(),
            at_ms: 1,
            lost_at_ms: None,
        };
        previews.record("one", Some("old"), Some(2), Some(note("old")));
        previews.record("two", Some("other"), Some(2), Some(note("other")));
        assert!(previews.take("one", Some("new")).is_none());
        assert!(previews.take("one", Some("old")).is_none());
        assert_eq!(previews.peek("two", Some("other")), Some(note("other")));
        assert_eq!(previews.peek("two", Some("other")), Some(note("other")));
        assert_eq!(previews.take("two", Some("other")), Some(note("other")));
        assert!(previews.take("two", Some("other")).is_none());
        previews.record("one", Some("old"), Some(2), Some(note("old")));
        previews.record("one", Some("new"), Some(2), Some(note("new")));
        assert_eq!(previews.take("one", Some("new")), Some(note("new")));
        previews.record("one", Some("no-note"), Some(2), None);
        assert!(previews.knows("one", Some("no-note"), Some(2)));
        assert!(!previews.knows("one", Some("no-note"), Some(3)));
        assert!(previews.peek("one", Some("no-note")).is_none());
        assert!(previews.take("one", Some("no-note")).is_none());
        assert!(!previews.knows("one", Some("no-note"), Some(2)));
    }
}
