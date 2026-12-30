//! Translate a frozen head into a pending admission on another harness.

pub mod agy;
pub mod app;
pub(in crate::runner) mod beside;
pub mod border;
pub mod broca;
pub mod calls;
mod fetch;
pub mod files;
mod first_view;
mod foreign;
mod leaving;
mod left;
pub mod mapping;
pub mod move_in;
#[cfg(test)]
mod numbers_gap;
mod package;
pub mod package_route;
pub mod pi;
mod reset;
mod restored;
pub mod result_cuts;
pub mod reverse;
pub mod sealed_list;
pub mod shared;
mod source;
pub mod spool;
pub mod state;
pub mod transcript;
pub(in crate::runner) mod waiting;

use super::{
    agent_data::{durable_reason_beside, reason},
    host::{ANTIGRAVITY, CLAUDE_CODE, OPENCODE2, PI},
    move_hosts::{self, MoveHosts, OpenCodeMove},
    route_session_ref,
    store::message_numbers::{Numbers, Stored},
    Refusal, Runner, SessionRecord,
};
use crate::{agent_data::cuts, neutral::views::Moved, runner_snapshot};
#[cfg(any(test, feature = "test-seams"))]
pub use app::test_moved_view_receipt;
pub use app::{admit, serve_route};
pub use border::{AfterBorder, Border};
use cortexkit_role_agent_data::refs::{is_session_ref, Ref, Refs};
use cortexkit_role_compaction::move_list;
pub use fetch::{PackageRoute, PackageSource, PageError};
use files::Files;
pub(in crate::runner) use foreign::Running;
pub use leaving::Leaving;
use move_in::{MoveIn, Setup};
use rusqlite::{Connection, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
pub(crate) use state::{active_holds, owns_cut};
use state::{Elsewhere, Intent, Phase};
use std::{
    collections::{BTreeMap, HashMap},
    io::{self, BufWriter, Write},
    path::PathBuf,
    sync::Arc,
};
use transcript::{Finished, MoveList, Transcript};
use uuid::Uuid;
use waiting::Waiting;

pub const TRANSLATE: &str = "harness_move.translate";
pub const ABORT: &str = "harness_move.abort";
pub const FREEZE: &str = "harness_move.freeze";
pub const LIST_PAGE: &str = "harness_move.list_page";
pub const INSTALL_VIEW: &str = "harness_move.install_view";
pub const RESET_DESTINATION: &str = "harness_move.reset_destination";
pub const SOURCE_PAGE: usize = 16;
const SOURCE_PAGE_BYTES: usize = 64 * 1024 * 1024;
pub const STAGING_BUDGET: std::time::Duration = std::time::Duration::from_secs(300);

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    ToClaude,
    ToOpenCode,
    /// From an OpenCode 2 or Claude Code head into a new Antigravity conversation.
    ToAntigravity,
    /// Into a new Pi session. Only for a move that leaves the closed messages in sealed files.
    ToPi,
}

pub struct Target {
    direction: Direction,
    id: Uuid,
    limits: Option<(u64, u64)>,
}

impl Direction {
    fn for_target(harness: &str) -> Result<Self, Refusal> {
        match harness {
            CLAUDE_CODE => Ok(Self::ToClaude),
            OPENCODE2 => Ok(Self::ToOpenCode),
            ANTIGRAVITY => Ok(Self::ToAntigravity),
            PI => Ok(Self::ToPi),
            _ => Err(unsupported_target()),
        }
    }

    pub fn target(self) -> &'static str {
        match self {
            Self::ToClaude => CLAUDE_CODE,
            Self::ToOpenCode => OPENCODE2,
            Self::ToAntigravity => ANTIGRAVITY,
            Self::ToPi => PI,
        }
    }

    /// The one harness whose own messages a move in this direction reads; `None` when it takes
    /// either OpenCode 2's or Claude Code's. A chat of any other harness moves from a package.
    pub fn source(self) -> Option<&'static str> {
        match self {
            Self::ToClaude => Some(OPENCODE2),
            Self::ToOpenCode => Some(CLAUDE_CODE),
            Self::ToAntigravity | Self::ToPi => None,
        }
    }

    pub fn native(self, id: Uuid) -> String {
        match self {
            Self::ToClaude | Self::ToAntigravity | Self::ToPi => id.to_string(),
            Self::ToOpenCode => format!("ses_{}", id.simple()),
        }
    }

    fn reference(self, id: Uuid) -> String {
        route_session_ref(self.target(), &self.native(id))
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Translate {
    pub session_ref: String,
    pub to: String,
    pub model: move_in::Model,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub through_mid: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub dry_run: bool,
    /// Translate only the messages after this one: the chat's closed messages up to it stay
    /// in sealed files. [`border::start`] stands for a chat without closed messages. Not part of the request's wire form, so no caller can set it yet.
    #[serde(skip)]
    pub border: Option<Border>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Abort {
    pub session_ref: String,
}

#[derive(Deserialize)]
struct Body {
    method: String,
    params: Value,
}

pub fn operation(bytes: &[u8]) -> Option<&'static str> {
    #[derive(Deserialize)]
    struct Method<'a> {
        #[serde(borrow)]
        method: &'a str,
    }
    match serde_json::from_slice::<Method<'_>>(bytes).ok()?.method {
        TRANSLATE => Some(TRANSLATE),
        ABORT => Some(ABORT),
        FREEZE => Some(FREEZE),
        LIST_PAGE => Some(LIST_PAGE),
        INSTALL_VIEW => Some(INSTALL_VIEW),
        RESET_DESTINATION => Some(RESET_DESTINATION),
        _ => None,
    }
}

#[cfg(any(test, feature = "test-seams"))]
pub async fn serve(runner: &Runner, bytes: &[u8]) -> Result<Value, Refusal> {
    serve_operator(runner, bytes).await
}

async fn serve_operator(runner: &Runner, bytes: &[u8]) -> Result<Value, Refusal> {
    let body: Body = serde_json::from_slice(bytes).map_err(invalid)?;
    match body.method.as_str() {
        TRANSLATE => {
            runner
                .translate(serde_json::from_value(body.params).map_err(invalid)?)
                .await
        }
        ABORT => {
            runner
                .abort_translation(serde_json::from_value(body.params).map_err(invalid)?)
                .await
        }
        RESET_DESTINATION => {
            runner
                .reset_destination(serde_json::from_value(body.params).map_err(invalid)?)
                .await
        }
        _ => Err(invalid("unknown harness_move method")),
    }
}

fn invalid(why: impl std::fmt::Display) -> Refusal {
    Refusal::new("invalid_request", &why.to_string(), None)
}

fn invalid_session_name(message: &str) -> Refusal {
    Refusal::new("invalid_params", message, None)
}

fn destination_held() -> Refusal {
    Refusal::new("held", "the destination session name is already held", None)
}

fn moving() -> Refusal {
    Refusal::new(
        "session_moving",
        "Another harness move is already open for this chat.",
        None,
    )
}

fn past_no_return() -> Refusal {
    Refusal::new(
        "harness_move_past_no_return",
        "The chat's memory has moved. Finish setting up the new chat instead.",
        None,
    )
}

fn unavailable(why: impl std::fmt::Display) -> Refusal {
    Refusal::new("unavailable", &why.to_string(), None)
}

fn message_id_repeated(mid: &str) -> Refusal {
    Refusal::new(
        "message_id_repeated",
        &format!("message id {mid} already names one of the chat's messages"),
        Some(json!({"mid": mid})),
    )
}

fn unsupported(why: &str) -> Refusal {
    Refusal::new("harness_move_not_supported", why, None)
}

fn unsupported_target() -> Refusal {
    unsupported("only OpenCode 2, Claude Code and Antigravity heads can be translated to")
}

pub fn disabled_target(direction: Direction) -> Refusal {
    let name = match direction {
        Direction::ToClaude => "Claude Code",
        Direction::ToOpenCode => "OpenCode 2",
        Direction::ToAntigravity => "Antigravity",
        Direction::ToPi => "Pi",
    };
    unavailable(format!("the {name} host is not enabled"))
}

enum Destination<'a, W> {
    Claude(mapping::Mapping, Box<Transcript<'a, W>>),
    OpenCode(reverse::Transcript<'a, W>),
    Antigravity(agy::Steps<W>),
    Pi(Box<pi::Transcript<'a, W>>),
}

impl<'a, W: Write> Destination<'a, W> {
    #[allow(clippy::too_many_arguments)]
    fn new(
        out: W,
        reference: &'a str,
        source: Leaving<'a>,
        target: &Target,
        route_name: &str,
        setup: &'a Setup,
        list: MoveList,
        claude_cwd: &'a str,
        hosts: &'a dyn MoveHosts,
    ) -> Result<Self, Refusal> {
        match target.direction {
            Direction::ToClaude => {
                let mapping = mapping::Mapping::new(hosts.claude_journal_format().line_limit);
                Ok(Self::Claude(
                    if list.detailed() {
                        mapping.apart()
                    } else {
                        mapping
                    },
                    Box::new(Transcript::new(out, target.id, claude_cwd, list, hosts)),
                ))
            }
            Direction::ToOpenCode => Ok(Self::OpenCode(
                reverse::Transcript::new(
                    out,
                    reference,
                    target.id,
                    source,
                    &setup.model,
                    list,
                    hosts,
                )
                .map_err(unavailable)?,
            )),
            Direction::ToAntigravity => {
                let names = border::step_names_after(list.first - 1, target.id);
                let steps = agy::Steps::new(out, list, source.harness == OPENCODE2);
                Ok(Self::Antigravity(steps.named(names)))
            }
            Direction::ToPi => {
                let folder = super::host::canonicalize_project_root(source.project_root)
                    .ok()
                    .and_then(|folder| folder.into_os_string().into_string().ok())
                    .ok_or_else(|| unavailable("the Pi move project could not be resolved"))?;
                let session = pi::Session {
                    source_ref: reference,
                    native: target.direction.native(target.id),
                    name: route_name.to_owned(),
                    folder,
                    created: source.last_activity,
                    provider: &setup.model.provider,
                };
                Ok(Self::Pi(Box::new(pi::Transcript::new(
                    out,
                    session,
                    list,
                    source.harness == OPENCODE2,
                    hosts,
                ))))
            }
        }
    }

    fn push(
        &mut self,
        source: mapping::Source,
        body: Option<&Value>,
        rides: BTreeMap<String, String>,
        cuts: result_cuts::SourceCuts,
    ) -> Result<(), Refusal> {
        match self {
            Self::Claude(mapping, transcript) => {
                for row in mapping
                    .push_counted(
                        source,
                        body.expect("forward mapping reads runner rows"),
                        rides,
                        &cuts,
                        transcript.spool(),
                    )
                    .map_err(unavailable)?
                {
                    transcript.push(row).map_err(unavailable)?;
                }
            }
            Self::OpenCode(transcript) => transcript
                .push_counted(source, body, &cuts)
                .map_err(unavailable)?,
            Self::Antigravity(steps) => steps
                .push(source, body, rides, &cuts)
                .map_err(unavailable)?,
            Self::Pi(transcript) => transcript
                .push(source, body, rides, &cuts)
                .map_err(unavailable)?,
        }
        Ok(())
    }

    /// Name a message that a restart left behind, which the destination doesn't get. The
    /// source's provider may end a summary at it, so it must find its number in the list.
    fn push_left_behind(&mut self, ordinal: u64, row: &Value) -> Result<(), Refusal> {
        let source = mapping::Source {
            mid: row["id"].as_str().unwrap_or_default().to_owned(),
            ordinal: Some(ordinal),
        };
        // A row without a type holds no part of the conversation for any destination.
        self.push(source, Some(row), BTreeMap::new(), Default::default())
    }

    /// Take one row of the pivot that every source is turned into. A source that makes its rows
    /// itself pushes nothing else ([`source`]).
    fn row(&mut self, row: mapping::Row) -> Result<(), Refusal> {
        match self {
            Self::Claude(_, transcript) => transcript.push(row).map_err(unavailable),
            Self::OpenCode(transcript) => transcript.row(row).map_err(unavailable),
            Self::Antigravity(steps) => steps.row(row).map_err(unavailable),
            Self::Pi(transcript) => transcript.row(row).map_err(unavailable),
        }
    }

    fn spool(&self) -> &spool::Spool {
        match self {
            Self::Claude(_, transcript) => transcript.spool(),
            Self::OpenCode(transcript) => transcript.spool(),
            Self::Antigravity(steps) => steps.spool(),
            Self::Pi(transcript) => transcript.spool(),
        }
    }

    /// What a move after a border collects for its list.
    fn detail(&mut self) -> Option<&mut sealed_list::Detail> {
        match self {
            Self::Claude(_, transcript) => transcript.detail(),
            Self::OpenCode(transcript) => transcript.detail(),
            Self::Antigravity(steps) => steps.detail(),
            Self::Pi(transcript) => transcript.detail(),
        }
    }

    /// Whether this destination carries the source's recorded tool-result cut counts.
    fn carries_cuts(&self) -> bool {
        match self {
            Self::Claude(..) | Self::Pi(_) => true,
            Self::OpenCode(transcript) => transcript.carries_cuts(),
            Self::Antigravity(_) => false,
        }
    }

    /// Whether a session of this runner goes on with the chat, and so serves its calls.
    fn keeps_calls(&self) -> bool {
        match self {
            Self::OpenCode(transcript) => !transcript.is_for_broca(),
            Self::Claude(..) | Self::Antigravity(_) | Self::Pi(_) => true,
        }
    }

    fn finish(self, numbers: Numbers) -> Result<Finished, Refusal> {
        match self {
            Self::Claude(mut mapping, mut transcript) => {
                for row in mapping.finish() {
                    transcript.push(row).map_err(unavailable)?;
                }
                transcript.finish(numbers)
            }
            Self::OpenCode(transcript) => transcript.finish(numbers),
            Self::Antigravity(steps) => steps.finish(numbers),
            Self::Pi(transcript) => transcript.finish(numbers),
        }
        .map_err(unavailable)
    }
}

fn recorded_model_mismatch() -> Refusal {
    Refusal::new(
        "harness_move_plan_mismatch",
        "a translation is already recorded for another target model",
        Some(json!({"field":"model"})),
    )
}

fn source_ref(reference: &str) -> Result<(), Refusal> {
    if is_session_ref(reference) {
        Ok(())
    } else {
        Err(invalid("session_ref must be a hosted session reference"))
    }
}

fn source_refs(reference: &str, harness: &str) -> rusqlite::Result<Refs> {
    let kind = crate::agent_data::REF_KINDS
        .iter()
        .find(|(candidate, _)| *candidate == harness)
        .map(|(_, kind)| *kind)
        .ok_or(rusqlite::Error::InvalidQuery)?;
    vec![Ref::new(kind, reference)]
        .try_into()
        .map_err(|_| rusqlite::Error::InvalidQuery)
}

pub struct Head {
    pub session: SessionRecord,
    first: u64,
    end: u64,
    pub newest: Option<String>,
}

impl Head {
    /// The head of a move whose messages come from a package when `packaged`, else from the
    /// harness.
    fn read_for(
        tx: &super::store::Tx<'_>,
        direction: Direction,
        packaged: bool,
    ) -> rusqlite::Result<Result<Self, Refusal>> {
        if !packaged {
            return Self::read(tx, direction);
        }
        let head = Self::read_source(tx, None)?;
        Ok(head.and_then(|head| {
            if head.session.harness == direction.target() {
                return Err(unsupported("the chat is on this harness already"));
            }
            Ok(head)
        }))
    }

    pub fn read(
        tx: &super::store::Tx<'_>,
        direction: Direction,
    ) -> rusqlite::Result<Result<Self, Refusal>> {
        let head = Self::read_source(tx, direction.source())?;
        let refused = match direction {
            Direction::ToAntigravity => {
                "only OpenCode 2 and Claude Code heads can move to Antigravity"
            }
            Direction::ToPi => "only OpenCode 2 and Claude Code heads can move to Pi",
            Direction::ToClaude | Direction::ToOpenCode => return Ok(head),
        };
        if let Ok(head) = &head {
            if !matches!(head.session.harness.as_str(), OPENCODE2 | CLAUDE_CODE) {
                return Ok(Err(unsupported(refused)));
            }
        }
        Ok(head)
    }

    fn read_source(
        tx: &super::store::Tx<'_>,
        harness: Option<&str>,
    ) -> rusqlite::Result<Result<Self, Refusal>> {
        let session = tx.session::<SessionRecord>()?;
        let Some(session) = session.filter(crate::agent_streams::is_agent_head) else {
            return Ok(Err(Refusal::new(
                "session_not_found",
                "the runner does not hold this agent head",
                None,
            )));
        };
        if let Some(harness) = harness.filter(|harness| session.harness != *harness) {
            return Ok(Err(unsupported(&format!(
                "this translation requires a {harness} source"
            ))));
        }
        let entries = tx.entry_catalog(&session.lineage)?;
        Ok(Ok(Self {
            session,
            first: entries.first_ordinal,
            end: entries.end,
            newest: entries.last_mid,
        }))
    }

    fn through_refusal(&self, through: Option<&str>) -> Option<Refusal> {
        through
            .filter(|mid| self.newest.as_deref() != Some(*mid))
            .map(|_| {
                let newest = self.newest.as_deref().unwrap_or("no message");
                Refusal::new(
                    "harness_move_newer_message",
                    &format!("the fenced source's newest message is {newest}"),
                    Some(json!({"newest_mid": self.newest})),
                )
            })
    }

    /// Without a border, the first view cuts through the idle head's last entry, so that has to
    /// be an assistant answer: a prompt there would merge with the next one on resume, and the
    /// cut would name nothing.
    ///
    /// After a border the view cuts no later than what it has summarized, so the newest messages
    /// stay as they are. A person who stops a turn leaves a prompt without an answer there, or a
    /// call; the translation gives a call that never finished its result.
    pub fn tail_refusal(&self, translated: &Finished) -> Option<Refusal> {
        let stopped =
            translated.tail_role == Some(mapping::Role::User) || translated.tail_has_tools;
        if translated.after_border.is_some() && stopped {
            return None;
        }
        tail_refusal(self.newest.as_deref(), translated)
    }
}

/// [`Head::tail_refusal`] for a chat whose newest message is `newest`.
///
/// A package from another module can also end in a prompt. A call at its end must be complete,
/// which its reader checks (`source.rs`): what became of an open one isn't known here.
fn tail_refusal(newest: Option<&str>, translated: &Finished) -> Option<Refusal> {
    let prompt = translated.after_border.is_some()
        && translated.tail_role == Some(mapping::Role::User)
        && !translated.tail_has_tools;
    if prompt {
        return None;
    }
    if translated.tail_has_tools {
        return Some(Refusal::new(
            "harness_move_newest_has_tools",
            "the newest entry has tool calls or tool results across the cut",
            None,
        ));
    }
    // The sealed prefix counts too. A single translated answer at ordinal
    // N + 1 already has N predecessors, even if none travelled in the package.
    let no_predecessor = if translated.after_border.is_some() {
        translated
            .list
            .newest
            .as_ref()
            .is_none_or(|last| last.ordinal <= 1)
    } else {
        translated.cut.is_none()
    };
    (no_predecessor
        || translated.tail_role != Some(mapping::Role::Assistant)
        || newest != translated.tail_source.as_ref().map(|s| s.mid.as_str()))
    .then(|| {
        Refusal::new(
            "harness_move_newest_not_standalone",
            "the newest message must map to a standalone assistant entry after a nonempty cut",
            None,
        )
    })
}

/// The chat of one move, as the steps after the checks at its source see it.
struct Chat<'a> {
    reference: &'a str,
    leaving: Leaving<'a>,
    newest: Option<&'a str>,
    /// `None` for a chat of another module, whose messages are nowhere in this store.
    head: Option<&'a Head>,
}

impl<'a> Chat<'a> {
    fn here(reference: &'a str, head: &'a Head) -> Self {
        Self {
            reference,
            leaving: (&head.session).into(),
            newest: head.newest.as_deref(),
            head: Some(head),
        }
    }

    /// The session of this store that the move is recorded with: the source, or the
    /// destination of a move whose source is another module's.
    fn recorded_with<'b>(&'b self, intent: &'b Intent) -> &'b str {
        match self.head {
            Some(_) => self.reference,
            None => &intent.destination,
        }
    }
}

/// How the compaction provider gets an entry from `session.entries`.
type Served = Box<
    dyn Fn(&cortexkit_role_compaction::read::Entry) -> cortexkit_role_compaction::read::Entry
        + Send
        + Sync,
>;

/// What an import knows of the chat beyond its request.
struct Import {
    /// What the package's header says for the move list. A build before the header had it
    /// wrote none, and then this runner's own records say it.
    list: Option<source::ListFacts>,
    /// `None` when the messages are read from the source's harness itself.
    package: Option<source::Package>,
}

pub use state::{
    admission, commit, committed_source, is_left, retiring_source, seed, seed_with_floor, Ready,
};

impl Runner {
    #[cfg(any(test, feature = "test-seams"))]
    pub fn test_move_artifacts(&self, reference: &str) -> Value {
        let (intent, _, _) = self
            .store
            .read(reference, |tx| state::at_source(tx.tx, reference))
            .unwrap()
            .unwrap();
        intent.answer(&Files::new(
            self.move_root().unwrap(),
            &intent,
            self.move_hosts.as_ref(),
        ))
    }

    /// The move that staged `reference`, and what it staged.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn test_staged_at(&self, reference: &str) -> Option<(Intent, Option<Ready>)> {
        self.store
            .read(reference, |tx| state::at_destination(tx.tx, reference))
            .unwrap()
            .map(|staged| (staged.intent, staged.ready))
    }

    /// Whether nobody holds a lock of session `reference`.
    #[cfg(any(test, feature = "test-seams"))]
    pub async fn test_is_free(&self, reference: &str) -> bool {
        let soon = std::time::Duration::from_millis(200);
        tokio::time::timeout(soon, async {
            drop(self.send_gate(reference).await);
            drop(self.lock(reference).await);
        })
        .await
        .is_ok()
    }

    pub(super) fn is_releasable_harness_source(
        &self,
        reference: &str,
    ) -> Result<bool, super::Error> {
        self.store.read(reference, |tx| {
            Ok(state::release_cut(tx.tx, reference)?.is_some())
        })
    }

    pub(super) fn cleanup_released_harness_source(&self, reference: &str) -> Result<(), Refusal> {
        if let Some(record) = self
            .store
            .read(reference, |tx| broca::at_source(tx.tx, reference))?
        {
            return self.remove_broca_translation(reference, &record, false);
        }
        let Some((intent, ready)) = self
            .store
            .read(reference, |tx| committed_source(tx.tx, reference))?
        else {
            return self.forget_left(reference);
        };
        let files = Files::new(self.move_root()?, &intent, self.move_hosts.as_ref());
        files.remove_list(&ready.list)?;
        files.clear_staging()?;
        let cut = intent.cut_id();
        self.store
            .cuts
            .db
            .with_conn_fenced(|tx| {
                crate::agent_data::fences::remove(tx, &cut)?;
                tx.execute("DELETE FROM runner_move_cut WHERE cut_id=?1", [&cut])?;
                super::store::sealed_moves::forget(tx, &cut)?;
                super::store::sealed_moves::forget_replies(tx, reference)
            })
            .map_err(unavailable)?;
        self.store.cuts.gate.thaw(&cut, [reference]);
        self.store.cuts.gate.lift_hold(&cut, reference);
        Ok(())
    }

    pub fn translated_marker_cut(&self, reference: &str) -> Result<Option<String>, Refusal> {
        self.store
            .read(reference, |tx| {
                let Some(session) = tx.session::<SessionRecord>()? else {
                    return Ok(None);
                };
                state::seed(tx.tx, reference, &session.lineage)
                    .map(|seed| seed.map(|seed| seed.cut))
            })
            .map_err(Into::into)
    }
    pub fn set_harness_move_root(&self, root: PathBuf) {
        if let Err(error) = files::clean_previews(&root, true) {
            tracing::warn!(%error, "could not clear harness move previews at startup");
        }
        if let Err(refusal) = files::clean_stale_spools(&root, |id| {
            self.store
                .cuts
                .db
                .with_read(|tx| state::has_staging(tx, id))
                .map_err(unavailable)
        }) {
            tracing::warn!(reason = %refusal.message, "could not remove stale harness move staging at startup");
        }
        if self.harness_move_root.set(root).is_ok() {
            self.settle_imports();
        }
    }

    pub fn expire_harness_move_previews(&self) {
        if let Some(root) = self.harness_move_root.get() {
            if let Err(error) = files::clean_previews(root, false) {
                tracing::warn!(%error, "could not remove old harness move previews");
            }
            self.expire_packages();
        }
    }

    pub(crate) fn move_root(&self) -> Result<&std::path::Path, Refusal> {
        self.harness_move_root
            .get()
            .map(PathBuf::as_path)
            .ok_or_else(|| unavailable("no harness move data directory"))
    }

    /// Refuse a start whose host didn't open the journal that the move wrote for it.
    pub async fn validate_move_attachment(
        &self,
        intent: &Intent,
        ready: &Ready,
        content: Option<&super::store::harness_content::ContentLocator>,
    ) -> Result<(), Refusal> {
        use super::store::harness_content::ContentLocator;
        if intent.direction() == Direction::ToPi {
            return self
                .validate_pi_move_attachment(intent, ready, content)
                .await;
        }
        if intent.direction() != Direction::ToClaude {
            return Ok(());
        }
        let files = Files::new(self.move_root()?, intent, self.move_hosts.as_ref());
        let expected = files.file.expect("Claude moves publish a journal");
        if !matches!(content, Some(ContentLocator::ClaudeCode {file, session})
            if *file == expected && *session == intent.native())
        {
            return Err(unavailable(
                "Claude Code did not attach the staged journal; abort is still available",
            ));
        }
        let seal = ready.journal.clone();
        // The Ready record binds the translated cut and tail to these sealed bytes.
        let matches = tokio::task::spawn_blocking(move || seal.open(&expected).is_ok())
            .await
            .map_err(unavailable)?;
        if !matches {
            return Err(unavailable(
                "Claude Code's staged journal is missing or changed; abort is still available",
            ));
        }
        Ok(())
    }

    /// Pi has added its own lines to the journal by now, about its model and thinking level, so
    /// only what the move wrote has to be there unchanged.
    async fn validate_pi_move_attachment(
        &self,
        intent: &Intent,
        ready: &Ready,
        content: Option<&super::store::harness_content::ContentLocator>,
    ) -> Result<(), Refusal> {
        use super::store::harness_content::ContentLocator;
        let files = Files::new(self.move_root()?, intent, self.move_hosts.as_ref());
        let expected = files.journal()?.to_owned();
        if !matches!(content, Some(ContentLocator::Pi {file, session})
            if *file == expected && *session == intent.native())
        {
            return Err(unavailable(
                "Pi did not attach the staged journal; abort is still available",
            ));
        }
        let seal = ready.journal.clone();
        let begins = tokio::task::spawn_blocking(move || seal.begins(&expected))
            .await
            .map_err(unavailable)??;
        if !begins {
            return Err(unavailable(
                "Pi's staged journal is missing or changed; abort is still available",
            ));
        }
        Ok(())
    }

    /// Whether a move staged the Pi session `reference`, started or not. A store that can't be
    /// read answers yes: the start itself then reports the fault, instead of a refusal that
    /// says Pi never takes one.
    pub(super) fn moved_to_pi(&self, reference: &str) -> bool {
        self.store
            .cuts
            .db
            .with_read(|tx| state::at_destination(tx, reference))
            .map_or(true, |staged| {
                staged.is_some_and(|staged| staged.intent.direction() == Direction::ToPi)
            })
    }

    /// The staged Pi session that `reference` names, while no start has committed it.
    fn staged_pi_move(&self, reference: &str) -> Result<Option<Intent>, super::Error> {
        let staged = self
            .store
            .read(reference, |tx| state::at_destination(tx.tx, reference))?;
        Ok(staged
            .filter(|staged| matches!(staged.phase, Phase::Pending))
            .map(|staged| staged.intent)
            .filter(|intent| intent.direction() == Direction::ToPi))
    }

    /// Whether `launch` starts the staged Pi session of a move on the journal it wrote at
    /// `paths`. No other launch may take over a journal that is already there.
    pub fn pending_pi_harness_move_at(
        &self,
        launch: &super::host::Launch,
        paths: &super::host::PrivateHostPaths,
    ) -> bool {
        let reference = &launch.session_ref;
        let Ok(Some(intent)) = self.staged_pi_move(reference) else {
            return false;
        };
        let native = launch.native_id.as_ref();
        intent.folder == launch.project_root
            && native.is_some_and(|native| native.0 == intent.native())
            && self
                .import_launch_paths(reference)
                .is_ok_and(|expected| &expected == paths)
    }

    /// The sessions that moves to Pi have staged and nobody has started yet.
    pub fn staged_pi_moves(&self) -> Result<Vec<String>, super::Error> {
        self.store
            .cuts
            .db
            .with_read(state::staged_pi)
            .map_err(Into::into)
    }

    fn move_opencode(&self) -> Result<&dyn MoveHosts, Refusal> {
        self.move_hosts
            .has_opencode2()
            .then_some(self.move_hosts.as_ref())
            .ok_or_else(|| disabled_target(Direction::ToOpenCode))
    }

    pub async fn move_target(
        &self,
        direction: Direction,
        id: Uuid,
        source: impl Into<Leaving<'_>>,
        setup: &Setup,
        preview: bool,
    ) -> Result<Target, Refusal> {
        let source = source.into();
        let model = setup.model.open();
        if preview
            && direction == Direction::ToOpenCode
            && !self.hosts.contains_key(direction.target())
        {
            return Ok(Target {
                direction,
                id,
                limits: None,
            });
        }
        let limits = match direction {
            Direction::ToClaude => self.claude_target_limits(&model),
            Direction::ToAntigravity => self.move_hosts.antigravity_limits(&model),
            Direction::ToPi => self
                .move_hosts
                .pi_limits(&model)
                .map_err(|_| unavailable("the Pi model catalog is not available"))?,
            Direction::ToOpenCode => self
                .move_opencode()?
                .opencode_limits(&model, source.project_root)
                .await
                .map_err(|_| unavailable("the OpenCode 2 model catalog is not available"))?,
        }
        .ok_or_else(|| {
            Refusal::new(
                "invalid_params",
                "the destination host does not report limits for the target model",
                Some(json!({"field":"model"})),
            )
        })?;
        Ok(Target {
            direction,
            id,
            limits: Some(limits),
        })
    }

    pub async fn translate(&self, request: Translate) -> Result<Value, Refusal> {
        self.translate_for(request, false).await
    }

    async fn translate_for(&self, request: Translate, app: bool) -> Result<Value, Refusal> {
        self.translate_from(request, app, None).await
    }

    /// [`Self::translate`]. With a package the messages come from there: only an import has
    /// one, and only then a chat can leave a harness whose own messages no mapping here reads.
    async fn translate_from(
        &self,
        request: Translate,
        app: bool,
        import: Option<&Import>,
    ) -> Result<Value, Refusal> {
        let packaged = import.is_some_and(|import| import.package.is_some());
        source_ref(&request.session_ref)?;
        if request.to == broca::HARNESS {
            if request.border.is_some() {
                return Err(unsupported("Model Runner moves don't take a border here"));
            }
            return if app {
                self.translate_broca(request).await
            } else {
                Err(unsupported(
                    "Model Runner moves require the app's frozen session route",
                ))
            };
        }
        let direction = Direction::for_target(&request.to)?;
        if direction == Direction::ToPi && request.border.is_none() {
            return Err(unsupported_target());
        }
        let destination = self.check_request(direction, &request)?;
        if request.through_mid.as_deref() == Some("")
            || (!request.dry_run && request.through_mid.is_none())
        {
            return Err(invalid(
                "through_mid must name the newest source message after wrap-up",
            ));
        }
        let root = self.move_root()?;
        if request.dry_run {
            return self.preview_translation(root, direction, request).await;
        }
        if !self.hosts.contains_key(direction.target()) {
            return Err(disabled_target(direction));
        }
        let reference = &request.session_ref;
        let _source = self.send_gate(reference).await;
        let (source, recorded, hold, broca_move) = self.store.read(reference, |tx| {
            // Validate a caller-named move's source before waiting for a second
            // send gate. A Claude route cannot also be its OpenCode source.
            let source = destination
                .as_ref()
                .map(|_| Head::read_for(tx, direction, packaged))
                .transpose()?;
            Ok((
                source,
                state::at_source(tx.tx, reference)?.is_some(),
                state::hold_at_source(tx.tx, reference)?,
                broca::at_source(tx.tx, reference)?.is_some(),
            ))
        })?;
        if broca_move {
            return Err(moving());
        }
        if let Some(head) = source {
            head?;
        }
        if app && hold.is_none() {
            return Err(if recorded {
                moving()
            } else {
                Refusal::new(
                    "harness_move_not_frozen",
                    "freeze the old chat before translating it",
                    None,
                )
            });
        }
        if !app && hold.is_some() {
            return Err(moving());
        }
        if !recorded {
            self.recover_restored(reference).await?;
            if let Some(border) = &request.border {
                let head = self
                    .store
                    .snapshot(reference, |tx| Head::read_for(tx, direction, packaged))??;
                self.check_border(reference, &head, border).await?;
            }
            // Observation can normally deliver queued work. Refuse work the store
            // already knows about rather than starting it while taking the cut.
            let waiting = Waiting::in_translation(&request, hold.as_deref());
            if let Some(refusal) = self.store.snapshot(reference, |tx| {
                self.busy_translation(tx.tx, reference, hold.as_deref(), waiting)
            })? {
                return Err(refusal);
            }
            let mut guard = Some(self.lock(reference).await);
            self.observe_locked_at_send(reference, &mut guard).await;
            self.observed(reference)?;
        }
        // A named destination can already have a host start in flight. Serialize
        // with it before checking that the route is free and reserving the move.
        let named_gate = match &destination {
            Some(destination) => Some(self.send_gate(destination).await),
            None => None,
        };
        let (head, intent, phase, ready) =
            self.freeze_translation_for(direction, &request, hold.as_deref(), packaged)?;
        let _destination = match named_gate {
            Some(gate) => gate,
            None => self.send_gate(&intent.destination).await,
        };
        let chat = Chat::here(reference, &head);
        self.stage_and_publish(&chat, &intent, (phase, ready), import, app)
            .await
    }

    /// Bring a recorded move to where its destination waits for the start, from wherever an
    /// earlier try stopped. The caller holds the send gates of the sessions of this store.
    async fn stage_and_publish(
        &self,
        chat: &Chat<'_>,
        intent: &Intent,
        (phase, ready): (Phase, Option<Ready>),
        import: Option<&Import>,
        app: bool,
    ) -> Result<Value, Refusal> {
        let files = Files::new(self.move_root()?, intent, self.move_hosts.as_ref());
        let ready = match phase {
            Phase::Pending | Phase::Committed => {
                if app {
                    return app::translation_answer(intent, ready.as_ref());
                }
                files.clear_staging()?;
                return Ok(intent.answer(&files));
            }
            Phase::Aborting => {
                return Err(unavailable(
                    "translation abort was interrupted; retry harness_move.abort",
                ))
            }
            Phase::Ready => {
                ready.ok_or_else(|| unavailable("ready translation has no recorded output"))?
            }
            Phase::Building => self.stage_from(&files, chat, intent, import).await?,
        };
        if let Err(refusal) = self
            .publish(chat.leaving.last_activity, &files, intent, &ready)
            .await
        {
            if app && refusal.code == "harness_move_destination_not_fresh" {
                let at = chat.recorded_with(intent);
                self.remove_translation(at, &files, intent, Some(&ready), true, None)
                    .await?;
            }
            return Err(refusal);
        }
        files.clear_staging()?;
        if app {
            app::translation_answer(intent, Some(&ready))
        } else {
            Ok(intent.answer(&files))
        }
    }

    /// Claude Code's limits for `model`, Anthropic's own or one that a company gateway serves.
    fn claude_target_limits(&self, model: &crate::management::OpenModel) -> Option<(u64, u64)> {
        self.move_hosts
            .claude_limits(&crate::management::OpenModel {
                provider: self.served_provider(&model.provider),
                id: model.id.clone(),
            })
    }

    /// Check what a request says about its destination, before anything is read. Answers the
    /// reference of a destination that the caller named.
    fn check_request(
        &self,
        direction: Direction,
        request: &Translate,
    ) -> Result<Option<String>, Refusal> {
        let destination = match (direction, request.session_name.as_deref()) {
            (Direction::ToClaude, Some(name)) if crate::moved_view::valid_session_name(name) => {
                Some(route_session_ref(direction.target(), name))
            }
            (Direction::ToClaude, Some(_)) => {
                return Err(invalid_session_name(
                    "session_name must be 1 to 128 ASCII letters, digits, underscores or hyphens",
                ));
            }
            (Direction::ToClaude, None) => {
                return Err(invalid_session_name(
                    "Claude Code moves require session_name",
                ));
            }
            // Only an import names these destinations, and only it gives a border.
            (Direction::ToOpenCode | Direction::ToAntigravity | Direction::ToPi, Some(name))
                if request.border.is_some() && crate::moved_view::valid_session_name(name) =>
            {
                Some(route_session_ref(direction.target(), name))
            }
            (Direction::ToOpenCode, Some(_)) => {
                return Err(invalid_session_name(
                    "OpenCode 2 moves do not take session_name",
                ));
            }
            (Direction::ToOpenCode, None) => None,
            (Direction::ToAntigravity, Some(_)) => {
                return Err(invalid_session_name(
                    "Antigravity moves do not take session_name",
                ));
            }
            (Direction::ToAntigravity, None) => None,
            (Direction::ToPi, _) => {
                return Err(invalid_session_name("Pi moves require session_name"));
            }
        };
        if direction == Direction::ToAntigravity
            && (request.model.provider != "google"
                || self
                    .move_hosts
                    .antigravity_limits(&request.model.open())
                    .is_none())
        {
            return Err(Refusal::new(
                "invalid_params",
                "the target must be a Google model whose limits Antigravity reports",
                Some(json!({"field":"model"})),
            ));
        }
        if direction == Direction::ToClaude
            && self.claude_target_limits(&request.model.open()).is_none()
        {
            return Err(Refusal::new(
                "invalid_params",
                "the target must be an Anthropic model whose limits Claude Code reports",
                Some(json!({"field":"model"})),
            ));
        }
        Ok(destination)
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub fn freeze_translation(
        &self,
        direction: Direction,
        request: &Translate,
    ) -> Result<(Head, Intent, Phase, Option<Ready>), Refusal> {
        self.freeze_translation_for(direction, request, None, false)
    }

    /// Translate `head` into OpenCode 2 import rows through `transcript` exactly as staging
    /// does, for tests that have no OpenCode 2 server to stage against.
    #[cfg(any(test, feature = "test-seams"))]
    pub async fn test_map_to_opencode<W: Write>(
        &self,
        reference: &str,
        head: &Head,
        transcript: reverse::Transcript<'_, W>,
    ) -> Result<Finished, Refusal> {
        self.map_translation(
            reference,
            head,
            Destination::OpenCode(transcript),
            None,
            None,
        )
        .await
    }

    /// Translate `reference` into memory as staging does, after the checks a border gets
    /// before a move is recorded, for tests that compare the output of two moves. With a border
    /// the list, after `change`, is held against the output as staging does.
    #[cfg(any(test, feature = "test-seams"))]
    pub async fn test_translate(
        &self,
        reference: &str,
        direction: Direction,
        model: &move_in::Model,
        border: Option<&Border>,
        hosts: &dyn MoveHosts,
        change: impl FnOnce(&mut move_list::MoveList),
    ) -> Result<(Finished, Vec<u8>, Option<move_list::MoveList>), Refusal> {
        let head = self
            .store
            .snapshot(reference, |tx| Head::read(tx, direction))??;
        if let Some(border) = border {
            self.check_border(reference, &head, border).await?;
        }
        let setup = Setup::source(&head.session, model)?;
        let target = Target {
            direction,
            id: Uuid::from_u128(7),
            limits: None,
        };
        let floor = self.move_floor(reference, &head.session, border)?;
        let numbers = self.source_numbers(reference, &head, floor)?;
        let list = self.move_list(
            &Chat::here(reference, &head),
            direction,
            floor,
            spool::Spool::memory(),
            border,
        );
        let mut bytes = Vec::new();
        let mut translated = self
            .map_translation(
                reference,
                &head,
                Destination::new(
                    &mut bytes,
                    reference,
                    (&head.session).into(),
                    &target,
                    &direction.native(target.id),
                    &setup,
                    list,
                    &head.session.project_root,
                    hosts,
                )?,
                numbers,
                border,
            )
            .await?;
        if let Some(refusal) = head.tail_refusal(&translated) {
            return Err(refusal);
        }
        self.collect_facts(reference, &head, &translated.list)?;
        let list = match border {
            Some(border) => {
                let target = Target {
                    limits: Some((200_000, 32_000)),
                    ..target
                };
                let file = tempfile::NamedTempFile::new().map_err(unavailable)?;
                std::fs::write(file.path(), &bytes).map_err(unavailable)?;
                let staged = self.staged_rows(border, direction, target.id, file.path())?;
                let (mut list, rows) = self
                    .sealed_list(
                        &Chat::here(reference, &head),
                        None,
                        &target,
                        direction.native(target.id),
                        &setup,
                        border,
                        &mut translated,
                    )
                    .await?;
                change(&mut list);
                sealed_list::compare(&list, &rows, &staged)?;
                Some(list)
            }
            None => None,
        };
        Ok((translated, bytes, list))
    }

    /// Two staged messages change places when a test asks for it with a file, so that the
    /// refusal of a difference can be seen from a whole move.
    #[cfg(any(test, feature = "test-seams"))]
    fn test_changed_rows(&self, mut staged: Vec<Value>) -> Result<Vec<Value>, Refusal> {
        if self
            .move_root()?
            .join(".test-swap-staged-messages")
            .exists()
        {
            staged.swap(0, 1);
        }
        Ok(staged)
    }

    fn freeze_translation_for(
        &self,
        direction: Direction,
        request: &Translate,
        hold: Option<&str>,
        packaged: bool,
    ) -> Result<(Head, Intent, Phase, Option<Ready>), Refusal> {
        let reference = &request.session_ref;
        let cuts = &self.store.cuts;
        let (head, intent, phase, ready, reservation) = cuts
            .db
            .with_conn_fenced(|tx| {
                let source = self.store.reading(tx, reference);
                let head = match Head::read_for(&source, direction, packaged)? {
                    Ok(head) => head,
                    Err(refusal) => return Ok(Err(refusal)),
                };
                let recorded = state::at_source(tx, reference)?;
                if let Some((intent, _, _)) = &recorded {
                    if hold.is_some() && !state::same_request(tx, intent, request)? {
                        return Ok(Err(moving()));
                    }
                }
                if let Some(refusal) = head.through_refusal(request.through_mid.as_deref()) {
                    return Ok(Err(refusal));
                }
                if let Some((intent, phase, ready)) = recorded {
                    if intent.setup.model != request.model {
                        return Ok(Err(recorded_model_mismatch()));
                    }
                    if let Some(refusal) = intent.name_mismatch(request.session_name.as_deref()) {
                        return Ok(Err(refusal));
                    }
                    // The staged files hold the messages after the recorded border.
                    if request.border.is_some() && request.border != intent.border {
                        return Ok(Err(border::mismatch()));
                    }
                    return Ok(Ok((head, intent, phase, ready, None)));
                }
                let waiting = Waiting::in_translation(request, hold);
                if let Some(refusal) = self.busy_translation(tx, reference, hold, waiting)? {
                    return Ok(Err(refusal));
                }
                if request.border.is_none()
                    && head.first > 1
                    && self.store.reading(tx, reference).border()?.is_some()
                {
                    return Ok(Err(border::required()));
                }
                let Some(native) = &head.session.launch.native_id else {
                    return Ok(Err(unavailable(
                        "the source has no recorded native session",
                    )));
                };
                // Without a border the first view has to come from a compaction provider.
                let setup = if request.border.is_some() {
                    Setup::of((&head.session).into(), &request.model)
                } else {
                    match Setup::source(&head.session, &request.model) {
                        Ok(setup) => setup,
                        Err(refusal) => return Ok(Err(refusal)),
                    }
                };
                let mut intent = match Intent::new(
                    hold.map(Uuid::parse_str)
                        .transpose()
                        .map_err(|_| rusqlite::Error::InvalidQuery)?
                        .unwrap_or_else(Uuid::new_v4),
                    &head.session,
                    direction,
                    setup,
                    request.session_name.clone(),
                ) {
                    Ok(intent) => intent,
                    Err(refusal) => return Ok(Err(refusal)),
                };
                intent.border = request.border.clone();
                if state::destination_held(tx, direction, &intent.destination)? {
                    let mut refusal = destination_held();
                    if hold.is_some() {
                        refusal.code = "harness_move_destination_not_fresh".into();
                    }
                    return Ok(Err(refusal));
                }
                if intent.native() == head.session.session {
                    return Ok(Err(Refusal::new(
                        "harness_move_destination_not_fresh",
                        "the destination must be a different, unused session",
                        None,
                    )));
                }
                let cut = intent.cut_id();
                let reservation = match cuts.gate.reserve(&cut, &[reference]) {
                    Ok(reservation) => reservation,
                    Err(blocked) => {
                        let (mut code, text) =
                            reason(Some(blocked[0].1), None).expect("blocked reserve has a reason");
                        if hold.is_some() && code != "session_moving" {
                            code = "session_busy";
                        }
                        return Ok(Err(Refusal::new(code, text, None)));
                    }
                };
                let refs = source_refs(reference, &head.session.harness)?;
                cuts::begin(
                    tx,
                    &cut,
                    &refs,
                    std::iter::once((
                        reference.as_str(),
                        head.session.session.as_str(),
                        native.0.as_str(),
                    )),
                )?;
                state::begin(tx, &intent, request)?;
                Ok(Ok((head, intent, Phase::Building, None, Some(reservation))))
            })
            .map_err(unavailable)??;
        if let Some(reservation) = reservation {
            reservation.committed();
        }
        Ok((head, intent, phase, ready))
    }

    fn busy_translation(
        &self,
        tx: &Transaction<'_>,
        reference: &str,
        hold: Option<&str>,
        waiting: Waiting,
    ) -> rusqlite::Result<Option<Refusal>> {
        let beside = waiting.beside(tx, reference)?;
        let (durable, run) = durable_reason_beside(tx, reference, &beside)?;
        Ok(
            reason(self.store.cuts.gate.blocked(reference, hold), durable).map(
                |(code, message)| {
                    let code = if hold.is_some() && code != "session_moving" {
                        "session_busy"
                    } else {
                        code
                    };
                    Refusal::new(code, message, run.map(|run_id| json!({"run_id": run_id})))
                },
            ),
        )
    }

    /// What keeps a frozen session from being idle, for a busy freeze answer: the
    /// reason's code and text, the run it concerns, and for a tool call in flight the
    /// oldest such call's tool, id and, when known, since when. The coordinator shows it
    /// while it waits, so a call left behind can be named instead of waited on.
    fn freeze_blocker(
        &self,
        tx: &Transaction<'_>,
        reference: &str,
        hold: Option<&str>,
        waiting: Waiting,
    ) -> rusqlite::Result<Option<Value>> {
        let beside = waiting.beside(tx, reference)?;
        let (durable, run) = durable_reason_beside(tx, reference, &beside)?;
        let Some((code, text)) = reason(self.store.cuts.gate.blocked(reference, hold), durable)
        else {
            return Ok(None);
        };
        let mut blocker = json!({"code": code, "text": text});
        if let Some(run) = run {
            blocker["run_id"] = json!(run);
        }
        if code == crate::runner::agent_data::TOOL_BUSY.0 {
            if let Some(call) = open_call(tx, reference)? {
                for (key, value) in call {
                    blocker[key] = value;
                }
            }
        }
        Ok(Some(blocker))
    }

    async fn preview_translation(
        &self,
        root: &std::path::Path,
        direction: Direction,
        request: Translate,
    ) -> Result<Value, Refusal> {
        let reference = &request.session_ref;
        self.recover_restored(reference).await?;
        let (head, busy, existing, held) = self.store.snapshot(reference, |tx| {
            let existing = state::at_source(tx.tx, reference)?;
            let held = if let (None, Some(name)) = (&existing, &request.session_name) {
                state::destination_held(
                    tx.tx,
                    direction,
                    &route_session_ref(direction.target(), name),
                )?
            } else {
                false
            };
            let busy = if existing.is_none() {
                self.busy_translation(tx.tx, reference, None, Waiting::Holds)?
            } else {
                None
            };
            Ok((Head::read(tx, direction)?, busy, existing, held))
        })?;
        let head = head?;
        let border = match &existing {
            Some((intent, _, _)) => intent.border.clone(),
            None => request.border.clone(),
        };
        if let Some(border) = &border {
            self.check_border(reference, &head, border).await?;
        } else if self.border_of(reference, head.first)?.is_some() {
            return Err(border::required());
        }
        let id = Uuid::new_v4();
        let route_name = request
            .session_name
            .clone()
            .unwrap_or_else(|| direction.native(id));
        let setup = Setup::source(&head.session, &request.model)?;
        let target = self
            .move_target(direction, id, &head.session, &setup, true)
            .await?;
        let floor = self.move_floor(reference, &head.session, border.as_ref())?;
        let numbers = self.source_numbers(reference, &head, floor);
        let list = root
            .join("harness-move-previews")
            .join(format!("{id}.json"));
        files::parents(&list)?;
        let messages = spool::Spool::temporary(list.parent().expect("preview has a folder"))
            .map_err(unavailable)?;
        let mut translated = self
            .map_translation(
                reference,
                &head,
                Destination::new(
                    io::sink(),
                    reference,
                    (&head.session).into(),
                    &target,
                    &route_name,
                    &setup,
                    self.move_list(
                        &Chat::here(reference, &head),
                        direction,
                        floor,
                        messages,
                        border.as_ref(),
                    ),
                    &head.session.project_root,
                    self.move_hosts.as_ref(),
                )?,
                numbers.as_ref().copied().unwrap_or(None),
                border.as_ref(),
            )
            .await?;
        let still_current = self
            .store
            .snapshot(reference, |tx| Head::read(tx, direction))??;
        if head.session.lineage != still_current.session.lineage
            || head.session.history_version != still_current.session.history_version
            || head.end != still_current.end
            || head.newest != still_current.newest
            || floor != self.move_floor(reference, &still_current.session, border.as_ref())?
        {
            return Err(unavailable(
                "the source changed while its move list was being read; retry",
            ));
        }
        let refusal = head
            .through_refusal(request.through_mid.as_deref())
            .or_else(|| {
                (!self.hosts.contains_key(direction.target())).then(|| disabled_target(direction))
            })
            .or(busy)
            .or_else(|| held.then(destination_held))
            .or_else(|| {
                let (intent, _, _) = existing.as_ref()?;
                intent.name_mismatch(request.session_name.as_deref())
            })
            .or_else(|| match existing {
                Some((intent, _, _)) if intent.setup.model != request.model => {
                    Some(recorded_model_mismatch())
                }
                Some((_, Phase::Aborting, _)) => Some(unavailable(
                    "translation abort was interrupted; retry harness_move.abort",
                )),
                Some((_, Phase::Pending | Phase::Committed | Phase::Ready, _)) => None,
                Some((_, Phase::Building, _)) | None => head.tail_refusal(&translated),
            })
            .or_else(|| numbers.clone().err().filter(|_| border.is_none()));
        if let Some(border) = &border {
            self.collect_facts(reference, &head, &translated.list)?;
            let (sealed, _) = self
                .sealed_list(
                    &Chat::here(reference, &head),
                    None,
                    &target,
                    route_name,
                    &setup,
                    border,
                    &mut translated,
                )
                .await?;
            files::write(&list, &sealed)?;
        } else {
            let move_in = MoveIn::new(
                self,
                &head.session,
                target,
                route_name,
                setup,
                translated.list,
            )
            .await;
            files::write(&list, &move_in)?;
        }
        let mut reply = json!({"move_list": list});
        if let Some(refusal) = refusal {
            reply["would_refuse"] = json!(refusal);
        }
        Ok(reply)
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub async fn stage_translation(
        &self,
        files: &Files,
        head: &Head,
        reference: &str,
        intent: &Intent,
    ) -> Result<Ready, Refusal> {
        self.stage_from(files, &Chat::here(reference, head), intent, None)
            .await
    }

    async fn stage_from(
        &self,
        files: &Files,
        chat: &Chat<'_>,
        intent: &Intent,
        import: Option<&Import>,
    ) -> Result<Ready, Refusal> {
        let at = chat.recorded_with(intent);
        let staged = async {
            let ready = tokio::time::timeout(
                STAGING_BUDGET,
                self.build_translation(files, chat, intent, import),
            )
            .await
            .map_err(|_| unavailable("translation exceeded the staging time budget"))??;
            self.store
                .cuts
                .db
                .with_conn_fenced(|tx| state::stage(tx, intent, Phase::Ready, Some(ready.clone())))
                .map_err(unavailable)?;
            Ok::<_, Refusal>(ready)
        }
        .await;
        match staged {
            Ok(ready) => Ok(ready),
            Err(mut refusal) => {
                if self
                    .remove_translation(at, files, intent, None, true, None)
                    .await
                    .is_ok()
                {
                    refusal.message.push_str(if chat.head.is_none() {
                        "; nothing was published or sent"
                    } else if self.check_move_intake(at).is_err() {
                        "; nothing was published or sent, and the old chat is still frozen"
                    } else {
                        "; nothing was published or sent and the source was thawed"
                    });
                } else {
                    refusal.message.push_str("; nothing was published or sent, but the source could not be thawed; retry harness_move.abort");
                }
                Err(refusal)
            }
        }
    }

    async fn build_translation(
        &self,
        files: &Files,
        chat: &Chat<'_>,
        intent: &Intent,
        import: Option<&Import>,
    ) -> Result<Ready, Refusal> {
        let reference = chat.reference;
        let deadline = std::time::Instant::now() + STAGING_BUDGET;
        let target = self
            .move_target(
                intent.direction(),
                intent.id,
                chat.leaving,
                &intent.setup,
                false,
            )
            .await?;
        files.prepare()?;
        files.clear_staging()?;
        let messages = spool::Spool::create(&files.spool, deadline).map_err(unavailable)?;
        let border = intent.border.as_ref();
        let list_facts = import.and_then(|import| import.list.as_ref());
        let floor = match (list_facts, chat.head) {
            (Some(list), _) => list.tag_floor,
            (None, Some(head)) => self.move_floor(reference, &head.session, border)?,
            (None, None) => return Err(calls::package_invalid("invalid_tag_floor")),
        };
        let numbers = match chat.head {
            Some(head) => self.source_numbers(reference, head, floor),
            None => Ok(None),
        };
        let mut file = crate::private_fs::temp_file_in(
            files
                .staged_file
                .parent()
                .expect("journal stage has a parent"),
        )
        .map_err(unavailable)?;
        let destination = Destination::new(
            BufWriter::new(&mut file),
            reference,
            chat.leaving,
            &target,
            &intent.route_name(),
            &intent.setup,
            self.move_list(chat, intent.direction(), floor, messages, border),
            intent.claude_project.as_deref().unwrap_or(&intent.folder),
            self.move_hosts.as_ref(),
        )?;
        let package = import.and_then(|import| import.package.as_ref());
        let (mut translated, complete_exchange) = match (package, border) {
            (Some(package), Some(border)) => {
                self.map_package(
                    chat,
                    package,
                    (intent.direction(), &intent.setup.model),
                    destination,
                    border,
                )
                .await?
            }
            _ => {
                let numbers = numbers.as_ref().copied().unwrap_or(None);
                let head = chat
                    .head
                    .ok_or_else(|| unavailable("the other module's package has no messages"))?;
                (
                    self.map_translation(reference, head, destination, numbers, border)
                        .await?,
                    false,
                )
            }
        };
        if !complete_exchange {
            let refused = match chat.head {
                Some(head) => head.tail_refusal(&translated),
                None => tail_refusal(chat.newest, &translated),
            };
            if let Some(refusal) = refused {
                return Err(refusal);
            }
        }
        // After a border the rows themselves say how they are numbered.
        let (numbers, checkpoint) = match &translated.after_border {
            Some(settled) => (settled.numbers, settled.checkpoint),
            None => {
                let numbers = numbers?;
                (numbers, translated.list.checkpoint(numbers))
            }
        };
        let tail = translated
            .list
            .newest
            .clone()
            .expect("the translated tail was checked");
        let app_move = match chat.head {
            Some(head) => {
                self.collect_facts(reference, head, &translated.list)?;
                self.store
                    .read(reference, |tx| state::hold_at_source(tx.tx, reference))?
                    .is_some()
            }
            // The package told them with each message.
            None => true,
        };
        files::persist(file, &files.staged_file)?;
        let messages = if let Some(border) = border {
            let staged =
                self.staged_rows(border, intent.direction(), intent.id, &files.staged_file)?;
            let (sealed, rows) = self
                .sealed_list(
                    chat,
                    list_facts,
                    &target,
                    intent.route_name(),
                    &intent.setup,
                    border,
                    &mut translated,
                )
                .await?;
            #[cfg(any(test, feature = "test-seams"))]
            let staged = self.test_changed_rows(staged)?;
            sealed_list::compare(&sealed, &rows, &staged)?;
            if let Some(elsewhere) = &intent.elsewhere {
                self.check_new_ids(&elsewhere.parts, &sealed).await?;
            }
            files::write(&files.staged_list, &sealed)?;
            app_move.then_some(sealed.messages.len() as u64)
        } else {
            let head = chat
                .head
                .ok_or_else(|| unavailable("another module's chat moves only after a border"))?;
            let messages = app_move
                .then(|| translated.list.messages.message_count())
                .transpose()
                .map_err(unavailable)?;
            let move_in = MoveIn::new(
                self,
                &head.session,
                target,
                intent.route_name(),
                intent.setup.clone(),
                translated.list,
            )
            .await;
            files::write(&files.staged_list, &move_in)?;
            messages
        };
        let list_info = messages
            .map(|messages| {
                std::fs::metadata(&files.staged_list).map(|file| state::ListInfo {
                    messages,
                    bytes: file.len(),
                })
            })
            .transpose()
            .map_err(unavailable)?;
        crate::private_fs::sync_regular(&files.spool).map_err(unavailable)?;
        if std::time::Instant::now() >= deadline {
            return Err(unavailable("translation exceeded the staging time budget"));
        }
        Ok(Ready {
            journal: files::Seal::record(&files.staged_file, deadline)?,
            list: files::Seal::record(&files.staged_list, deadline)?,
            spool: files::digest(&files.spool, deadline)?,
            after_border: border.map(|border| AfterBorder {
                border: border.clone(),
                marker: translated
                    .after_border
                    .as_ref()
                    .and_then(|settled| settled.marker.clone()),
                resumes_above: translated
                    .after_border
                    .as_ref()
                    .map_or(border.tag_checkpoint, |settled| settled.high)
                    .max(floor),
            }),
            cut: match (translated.cut, border) {
                (Some(cut), _) => cut.mid,
                (None, Some(border)) => border.mid.clone(),
                (None, None) => return Err(unavailable("the translation has no cut")),
            },
            tail,
            numbers,
            tag_floor: floor,
            checkpoint: Some(checkpoint),
            import_may_have_reached_host: false,
            list_info,
        })
    }

    /// The highest part number the source gave, which the destination numbers new parts
    /// above ([`Self::tag_floor`]). With a border the numbers of the closed messages come
    /// from it: reading their rows would make the move slower with every closed message.
    fn move_floor(
        &self,
        reference: &str,
        session: &SessionRecord,
        border: Option<&Border>,
    ) -> Result<u64, Refusal> {
        let Some(border) = border else {
            return Ok(self.tag_floor(reference, session)?.unwrap_or(0));
        };
        // A chat without a compaction provider shows no numbers, but may have brought some.
        let (shown, checkpoint) = match self.compaction().filter(|_| session.compaction.is_some()) {
            Some(compaction) => (
                compaction
                    .sessions
                    .highest_shown_number(reference)
                    .map_err(unavailable)?,
                compaction
                    .sessions
                    .moved(reference)
                    .map_err(unavailable)?
                    .map(|moved| moved.checkpoint),
            ),
            None => {
                let seed = self.store.read(reference, |tx| {
                    seed_with_floor(tx.tx, reference, &session.lineage)
                })?;
                (seed.map(|(seed, _)| seed.tag_floor), None)
            }
        };
        let given = self.store.read(reference, |tx| {
            if border::is_start(border) {
                return tx.highest_given();
            }
            let from = match tx.entry_ordinal(&session.lineage, &border.mid)? {
                // The border already gives the checkpoint through this row. Its old
                // positional index can be higher than the original move checkpoint.
                Some(at) => at.saturating_add(1),
                None => tx.window_first(&session.lineage)?,
            };
            tx.highest_given_from(from)
        })?;
        Ok(border
            .tag_checkpoint
            .max(shown.max(given).max(checkpoint).unwrap_or(0)))
    }

    /// The empty move list of a translation from `head`. With a border it numbers its entries
    /// from there on and knows which ids the source's messages up to it have.
    fn move_list(
        &self,
        chat: &Chat<'_>,
        direction: Direction,
        floor: u64,
        messages: spool::Spool,
        border: Option<&Border>,
    ) -> MoveList {
        let list = MoveList::new(floor, messages);
        let Some(border) = border else { return list };
        let (store, reference) = (self.store.clone(), chat.reference.to_owned());
        let lineage = chat.head.map(|head| head.session.lineage.clone());
        let last = border.mid.clone();
        list.after_border(
            border.ordinal,
            Box::new(move |mid| {
                if mid == last {
                    return Ok(true);
                }
                // Another module's closed messages are looked up in its files once every new id
                // is known ([`Self::check_new_ids`]).
                let Some(lineage) = &lineage else {
                    return Ok(false);
                };
                store
                    .read(&reference, |tx| {
                        let Some(at) = tx.entry_ordinal(lineage, mid)? else {
                            return Ok(false);
                        };
                        Ok(tx
                            .entry_ordinal(lineage, &last)?
                            .is_some_and(|last| at <= last))
                    })
                    .map_err(io::Error::other)
            }),
            sealed_list::Detail::new(
                [OPENCODE2, CLAUDE_CODE]
                    .into_iter()
                    .find(|harness| chat.head.is_some() && *harness == chat.leaving.harness),
                direction.target(),
                border.tag_checkpoint,
            ),
        )
    }

    fn source_numbers(&self, reference: &str, head: &Head, floor: u64) -> Result<Numbers, Refusal> {
        let Some(newest) = &head.newest else {
            return Ok(None);
        };
        let numbers = self
            .store
            .read(reference, |tx| tx.message_numbers(&[newest]))?;
        match numbers.as_slice() {
            [Stored::Row(numbers)] => Ok(*numbers),
            _ if floor == 0 => Ok(None),
            _ => Err(unavailable(
                "the source's newest message has no recorded part numbers",
            )),
        }
    }

    async fn map_translation<W: Write>(
        &self,
        reference: &str,
        head: &Head,
        mut destination: Destination<'_, W>,
        numbers: Numbers,
        border: Option<&Border>,
    ) -> Result<Finished, Refusal> {
        let forward = head.session.harness == OPENCODE2;
        let carry_cuts = destination.carries_cuts();
        // After a border the facts of the calls go along beside their messages.
        let keeps_calls = border.is_none() && destination.keeps_calls();
        // A body without an id of its own holds the message apart from what stands beside it.
        let bare = super::store::entry_codec::for_session(&head.session)
            .map_err(|_| unavailable("the source's harness has no entry codec"))?
            .ids_from_index();
        let parked = (!forward && (head.session.host.is_none() || head.session.content.is_some()))
            .then(|| ParkedJournal::open(reference, &head.session, &self.store.content))
            .transpose()?;
        let line = self.whole_line(reference, &head.session).await?;
        if let Some(detail) = destination.detail() {
            detail.cut = self
                .view_cut(reference, head, &line)?
                .map_or(0, |(_, number)| number);
        }
        let mut next = match border {
            Some(border) => self.after_border(reference, head, &line, border)?,
            None => head.first,
        };
        let mut left = match border {
            Some(border) => self.left_behind(reference, head, &line, border).await?,
            // The older list names a message that isn't moved by its id and number alone.
            None => line
                .left_after(0)
                .into_iter()
                .map(|(before, ordinal, mid)| (before, ordinal, json!({"id": mid})))
                .collect(),
        }
        .into_iter()
        .peekable();
        while next < head.end {
            tokio::task::yield_now().await;
            let (page, bound) = self.store.snapshot(reference, |tx| {
                let page = tx.entry_page_index(
                    &head.session.lineage,
                    next,
                    SOURCE_PAGE,
                    SOURCE_PAGE_BYTES,
                )?;
                // A Claude Code source keeps the counts its intake bound by stored message
                // and result part: one indexed lookup per message of the page.
                let mut bound = BTreeMap::new();
                if carry_cuts && !forward {
                    for entry in page.entries.iter().filter(|entry| entry.ordinal < head.end) {
                        match result_cuts::claude_cuts(tx, &entry.mid)? {
                            Ok(cuts) if cuts.is_empty() => {}
                            Ok(cuts) => {
                                bound.insert(entry.mid.clone(), cuts);
                            }
                            Err(why) => return Ok((page, Err(why))),
                        }
                    }
                }
                Ok((page, Ok(bound)))
            })?;
            let mut bound = bound.map_err(unavailable)?;
            let entries = page
                .entries
                .into_iter()
                .take_while(|entry| entry.ordinal < head.end)
                .collect::<Vec<_>>();
            if entries.first().is_none_or(|entry| entry.ordinal != next) {
                return Err(unavailable(
                    "the source's message index changed while translating",
                ));
            }
            let wanted: Vec<_> = entries
                .iter()
                .filter(|entry| entry.origin == "host")
                .map(|entry| entry.mid.clone())
                .collect();
            let mut rides = if forward {
                let assistants: Vec<_> = entries
                    .iter()
                    .filter(|entry| entry.role == "assistant")
                    .map(|entry| entry.mid.as_str())
                    .collect();
                self.result_ride_suffixes(reference, &head.session.lineage, &assistants)?
            } else {
                BTreeMap::new()
            };
            let mut bodies = if let Some(journal) = &parked {
                journal.rows(wanted).await?
            } else {
                self.host_messages(reference, &head.session, &wanted)
                    .await
                    .map_err(unavailable)?
            };
            let mut rows = Vec::with_capacity(entries.len());
            for entry in entries {
                let body = if entry.origin == "host" {
                    Some(bodies.remove(&entry.mid).ok_or_else(|| {
                        unavailable(format!(
                            "{} did not return {}",
                            head.session.harness, entry.mid
                        ))
                    })?)
                } else if forward {
                    Some(serde_json::from_str(&entry.raw).map_err(unavailable)?)
                } else {
                    None
                };
                rows.push((entry, body));
            }
            if carry_cuts && forward {
                bound = self.opencode_result_cuts(reference, &head.session, &rows)?;
            }
            for (entry, body) in rows {
                next = entry.ordinal + 1;
                let body = body.map(Arc::new);
                let source = mapping::Source {
                    mid: entry.mid.clone(),
                    ordinal: line.mapped(entry.ordinal),
                };
                while let Some((_, ordinal, row)) =
                    left.next_if(|(before, ..)| *before <= entry.ordinal)
                {
                    match destination.detail() {
                        Some(detail) => detail.source(ordinal, Arc::new(row))?,
                        None => destination.push_left_behind(ordinal, &row)?,
                    }
                }
                if let Some(detail) = destination.detail() {
                    if let (Some(ordinal), Some(body)) = (source.ordinal, &body) {
                        detail.source(ordinal, body.clone())?;
                    }
                    detail.moved.push(source.mid.clone());
                }
                if let Some(body) = body.as_deref().filter(|_| keeps_calls) {
                    let message = if bare { &body["message"] } else { body };
                    let calls = self.served_calls(reference, &head.session, &entry, message)?;
                    destination
                        .spool()
                        .keep_calls(&source.mid, &calls)
                        .map_err(unavailable)?;
                }
                let suffixes = rides.remove(&source.mid).unwrap_or_default();
                let cuts = bound.remove(&source.mid).unwrap_or_default();
                destination.push(source, body.as_deref(), suffixes, cuts)?;
            }
        }
        if let Some(detail) = destination.detail() {
            for (_, ordinal, row) in left {
                detail.source(ordinal, Arc::new(row))?;
            }
        }
        whole(destination.finish(numbers)?)
    }

    /// The messages after `border` that a restart left behind, in the source's order: the
    /// index ordinal of the entry each sits before, its number in the chat and its row. They
    /// aren't moved, but the source's provider knows them by their numbers, so the list names
    /// them.
    async fn left_behind(
        &self,
        reference: &str,
        head: &Head,
        line: &super::compaction::before::Line,
        border: &Border,
    ) -> Result<Vec<(u64, u64, Value)>, Refusal> {
        let left = line.left_after(border.ordinal);
        if left.is_empty() {
            return Ok(Vec::new());
        }
        let mids: Vec<String> = left.iter().map(|(_, _, mid)| mid.clone()).collect();
        let mut rows = self
            .host_messages(reference, &head.session, &mids)
            .await
            .map_err(unavailable)?;
        left.into_iter()
            .map(|(before, ordinal, mid)| {
                let row = rows.remove(&mid).ok_or_else(|| {
                    unavailable(format!("{} did not return {mid}", head.session.harness))
                })?;
                Ok((before, ordinal, row))
            })
            .collect()
    }

    /// Put the source's display facts of what moves into the translation's spool. A move after a
    /// border has them from [`Self::told_sources`] and takes only the sends here, which the
    /// runner reads itself. Without a border the runs of the messages go along too.
    fn collect_facts(&self, reference: &str, head: &Head, list: &MoveList) -> Result<(), Refusal> {
        let methods = super::reply_method::enabled(&head.session.harness);
        // A rolled-back snapshot writer rejects unknown imported display kinds.
        let turn_end_stamps = self.serves_turn_end_stamps();
        self.store
            .read(reference, |tx| match &list.detail {
                Some(detail) => list
                    .messages
                    .collect_sends_of(tx.tx, reference, &detail.moved),
                None => {
                    list.messages
                        .collect_facts(tx.tx, reference, methods, turn_end_stamps)?;
                    list.messages
                        .collect_runs(tx.tx, reference, &head.session.lineage)
                }
            })
            .map_err(Into::into)
    }

    /// What `session.read` serves beside the source's messages after `border`, by their numbers.
    async fn told_sources(
        &self,
        reference: &str,
        border: &Border,
        bodies: &super::closed::Bodies,
    ) -> Result<beside::Sources, Refusal> {
        let history = self.closed_history(reference).await?;
        let mut sources = beside::Sources::new();
        let mut base = Some(super::closed::ClosedBase {
            ordinal: border.ordinal,
            tag: border.tag_checkpoint,
        });
        while let Some(from) = base {
            let (messages, next) = self
                .facts_page(&history, from.ordinal + 1, base, bodies)
                .await?;
            let mids: Vec<&str> = messages.iter().map(|m| m.entry.mid.as_str()).collect();
            let moved = self.store.read(reference, |tx| tx.moved_messages(&mids))?;
            for message in messages {
                // The index's time, which a read serves. The harness's own can differ from it.
                let written_at = message.facts.get("written_at").and_then(Value::as_u64);
                let written_at = written_at.unwrap_or(message.entry.written_at);
                let told = package::facts::told(&message)?;
                let moved = moved
                    .get(&message.entry.mid)
                    .and_then(|m| m.beside.as_ref());
                let source = beside::Source {
                    written_at,
                    results_at: moved.and_then(|beside| beside.results_at),
                    told,
                };
                sources.insert(message.entry.ordinal, source);
            }
            base = next;
        }
        Ok(sources)
    }

    /// The version 2 list of a move after `border`, from what `translated` collected, and what
    /// the staged messages are held against.
    #[allow(clippy::too_many_arguments)]
    async fn sealed_list(
        &self,
        chat: &Chat<'_>,
        facts: Option<&source::ListFacts>,
        target: &Target,
        route_name: String,
        setup: &Setup,
        border: &Border,
        translated: &mut Finished,
    ) -> Result<(move_list::MoveList, sealed_list::Rows), Refusal> {
        use cortexkit_role_compaction::{read, setup::ModelRef};

        let source = &chat.leaving;
        let list = &mut translated.list;
        let mut detail = list
            .detail
            .take()
            .ok_or_else(|| unavailable("the translation collected no origins"))?;
        let compaction = self
            .compaction()
            .ok_or_else(|| unavailable("this module holds no compaction state"))?;
        let (context_window, output_limit) = target
            .limits
            .ok_or_else(|| disabled_target(target.direction))?;
        let provider = facts.and_then(|facts| facts.compaction.as_ref());
        let (sources, served): (_, Served) = match chat.head {
            Some(_) => {
                let sources = self.told_sources(chat.reference, border, &detail.bodies);
                let compact = compaction.sessions.compact_form(chat.reference);
                (sources.await?, Box::new(compact.map_err(unavailable)?))
            }
            None => {
                let provider = provider.map(|item| item.provider.as_str());
                let sources = std::mem::take(&mut detail.told);
                (sources, self.compact_for(provider).await?)
            }
        };
        let rows = detail.finish(
            &list.messages,
            &sources,
            sealed_list::Numbering {
                first: border.ordinal + 1,
                tag: border.tag_checkpoint,
                owner: match source.owner {
                    subc_protocol::Principal::Reserved { module_id } => Some(module_id.clone()),
                    _ => None,
                },
                served,
            },
        )?;
        let (Some(newest), Some(source_newest)) = (rows.messages.last(), rows.source_newest())
        else {
            return Err(Refusal::new(
                "harness_move_newest_not_standalone",
                "no message is in use after the border",
                None,
            ));
        };
        let newest = read::Cursor::new(
            newest.entry.ordinal,
            newest.entry.mid.clone(),
            newest.entry.digest.clone(),
        );
        let preserved = self
            .preserved_reasoning(&setup.model.provider, &setup.model.model)
            .await;
        let context = move_list::MoveContext {
            session: read::SessionRef::new(crate::MODULE_ID, target.direction.target(), route_name),
            source_harness: source.harness.to_owned(),
            source_session: source.session.to_owned(),
            // A list without one is only compared, never served.
            preset: setup.preset.clone().unwrap_or_default(),
            // The provider learns the project from the scope its Setup route is bound
            // under, and the moved chat's route is bound under the same one.
            project: source
                .project
                .map(|id| move_list::MoveProject::new(id, source.project_root)),
            model: ModelRef::new(&setup.model.provider, &setup.model.model),
            context_window,
            output_reserve: super::compaction::output_reserve(context_window, output_limit),
            rules: crate::neutral::setup::rules(&setup.model.model, preserved),
            now: self.now(),
            tag_floor: Some(list.tag_floor),
        };
        let messages = rows.messages.clone();
        let mut sealed = if border::is_start(border) {
            move_list::MoveList::without_border(context, source_newest, newest, messages)
        } else {
            let border = border.clone();
            move_list::MoveList::new(context, border, source_newest, newest, messages)
        };
        sealed.view = match facts {
            Some(_) => provider.and_then(|item| item.view.clone()),
            None => {
                let views = compaction.sessions.views(chat.reference);
                views.map_err(unavailable)?.applied.clone()
            }
        };
        sealed_list::check(&sealed)?;
        Ok((sealed, rows))
    }

    /// The staged messages of a move after `border` as the destination's harness will serve
    /// them, in its order. `id` names the new conversation.
    fn staged_rows(
        &self,
        border: &Border,
        direction: Direction,
        id: Uuid,
        path: &std::path::Path,
    ) -> Result<Vec<Value>, Refusal> {
        let open = || {
            crate::private_fs::open_regular(path)
                .map(io::BufReader::new)
                .map_err(unavailable)
        };
        let rows = match direction {
            Direction::ToClaude => self
                .store
                .content
                .adapters
                .claude_code_journal(path, 0)
                .transcript()
                .map_err(unavailable)?,
            Direction::ToOpenCode => {
                let mut import: Value = serde_json::from_reader(open()?).map_err(unavailable)?;
                match import["messages"].take() {
                    Value::Array(rows) => rows,
                    _ => return Err(unavailable("the staged import holds no messages")),
                }
            }
            Direction::ToAntigravity => {
                let names = border::step_names_after(border.ordinal, id);
                serde_json::Deserializer::from_reader(open()?)
                    .into_iter()
                    .zip(0..)
                    .map(|(step, at)| {
                        step.map(|step| agy::body(&names.mid(at), &step))
                            .map_err(unavailable)
                    })
                    .collect::<Result<_, _>>()?
            }
            Direction::ToPi => {
                let native = self.move_hosts.pi_header(path).map_err(unavailable)?;
                let native = native.as_ref().and_then(|header| header["id"].as_str());
                let native =
                    native.ok_or_else(|| unavailable("the staged journal has no header"))?;
                let rows = self
                    .move_hosts
                    .import_pi_rows(path, native)
                    .map_err(unavailable)?;
                // Pi's marker is an entry of its file, but no message.
                rows.into_iter()
                    .filter(|row| row["type"] != "compaction")
                    .collect()
            }
        };
        Ok(rows)
    }

    /// The recorded cut counts of the finished tool results the OpenCode 2 rows `rows`
    /// of one source page hold, by source message id. One store snapshot, taken after the
    /// page's host read and only when a row holds a finished result, looks each call up
    /// under its served keys.
    fn opencode_result_cuts(
        &self,
        reference: &str,
        session: &SessionRecord,
        rows: &[(super::store::entries::Entry, Option<Value>)],
    ) -> Result<BTreeMap<String, result_cuts::SourceCuts>, Refusal> {
        let counted: Vec<(&str, &Value)> = rows
            .iter()
            .filter_map(|(entry, body)| {
                let body = body.as_ref()?;
                result_cuts::has_finished_tools(body).then_some((entry.mid.as_str(), body))
            })
            .collect();
        if counted.is_empty() {
            return Ok(BTreeMap::new());
        }
        let keys = super::call_identity::CallKeys::of(session);
        self.store
            .snapshot(reference, |tx| {
                let mut found = BTreeMap::new();
                for (mid, body) in &counted {
                    match result_cuts::opencode_cuts(tx, &keys, body)? {
                        Ok(cuts) if cuts.is_empty() => {}
                        Ok(cuts) => {
                            found.insert((*mid).to_owned(), cuts);
                        }
                        Err(why) => return Ok(Err(why)),
                    }
                }
                Ok(Ok(found))
            })?
            .map_err(unavailable)
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub async fn publish_translation(
        &self,
        head: &Head,
        files: &Files,
        intent: &Intent,
        ready: &Ready,
    ) -> Result<(), Refusal> {
        self.publish(head.session.last_activity, files, intent, ready)
            .await
    }

    async fn publish(
        &self,
        last_activity: u64,
        files: &Files,
        intent: &Intent,
        ready: &Ready,
    ) -> Result<(), Refusal> {
        ready.list.open(&files.staged_list)?;
        let _verified_spool = files::verified(&files.spool, &ready.spool)?;
        let spool = spool::Spool::read(&files.spool).map_err(unavailable)?;
        if !spool.matches(ready).map_err(unavailable)? {
            return Err(unavailable("the staged move list does not match the recorded cut and tail; abort is still available"));
        }
        // The send gates own these writes. A detached task could keep writing the
        // destination's still-private facts after an abort has erased them.
        spool
            .publish_display(&self.store, &intent.destination, std::thread::yield_now)
            .map_err(unavailable)?;
        // The destination's results show the counts their source results carried, in the
        // same still-private stage as the display facts and removed with them.
        spool
            .publish_result_cuts(&self.store, &intent.destination, std::thread::yield_now)
            .map_err(unavailable)?;
        let mut published = ready.clone();
        if intent.direction() == Direction::ToOpenCode {
            let import = ready.journal.open(&files.staged_file)?;
            published.import_may_have_reached_host = true;
            self.move_opencode()?
                .import_opencode(
                    import,
                    &opencode_move(intent, ready),
                    Box::new(|| {
                        self.store
                            .cuts
                            .db
                            .with_conn_fenced(|tx| {
                                state::stage(tx, intent, Phase::Ready, Some(published.clone()))
                            })
                            .map_err(unavailable)
                    }),
                )
                .await?;
            #[cfg(any(test, feature = "test-seams"))]
            if std::fs::remove_file(self.move_root()?.join(".test-lose-harness-import-reply"))
                .is_ok()
            {
                return Err(Refusal::new(
                    "unavailable",
                    "synthetic lost import reply",
                    Some(json!({"native":intent.native()})),
                ));
            }
        }
        if intent.direction() == Direction::ToAntigravity {
            let steps = ready.journal.open(&files.staged_file)?;
            self.move_hosts
                .publish_antigravity(intent.id, &intent.setup.model.open(), steps)
                .await?;
        }
        if intent.direction() == Direction::ToPi {
            files::parents(files.journal()?)?;
        }
        files.publish(&ready.journal, &ready.list)?;
        let messages = match &ready.after_border {
            Some(_) => spool.beside().map_err(unavailable)?,
            None => Vec::new(),
        };
        // After a border each message's run stands beside it already.
        let runs = match &ready.after_border {
            Some(_) => Vec::new(),
            None => spool.runs().map_err(unavailable)?,
        };
        let newest = &ready.tail;
        self.store
            .cuts
            .db
            .with_conn_fenced(|tx| {
                runner_snapshot::stage_translation(
                    tx,
                    runner_snapshot::Translation {
                        destination: &intent.destination,
                        harness: intent.direction().target(),
                        session: &intent.route_name(),
                        lineage: &format!("lin_move_{}", intent.id.simple()),
                        last_activity,
                        moved: Moved {
                            through: ready.cut.clone(),
                            checkpoint: ready.window_checkpoint(),
                        },
                        move_in_tag_floor: match &ready.after_border {
                            Some(after) => Some(after.resumes_above),
                            None => ready.checkpoint.map(|_| ready.tag_floor),
                        },
                        newest: &newest.mid,
                        ordinal: newest.ordinal,
                        numbers: ready.numbers,
                        border: ready.after_border.clone(),
                        messages: &messages,
                        runs: &runs,
                    },
                )
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
                left::join(&self.store, tx, intent)?;
                state::stage(tx, intent, Phase::Pending, Some(published))
            })
            .map_err(unavailable)
    }

    /// Abort is safe only while the old chat can resume using its own memory.
    /// Model Runner owns the import and first view, so Prefrontal must not call
    /// abort after Magic Context moves the memory; Thalamus sees neither operation.
    pub async fn abort_translation(&self, request: Abort) -> Result<Value, Refusal> {
        self.abort_translation_for(request, false).await
    }

    /// [`Self::abort_translation`]. With `keep_hold` only the destination is dropped: the old
    /// chat stays frozen for another try.
    async fn abort_translation_for(
        &self,
        request: Abort,
        keep_hold: bool,
    ) -> Result<Value, Refusal> {
        let reference = &request.session_ref;
        source_ref(reference)?;
        let _source = self.send_gate(reference).await;
        self.abort_translation_held(reference, keep_hold, None)
            .await
    }

    async fn abort_translation_held(
        &self,
        reference: &str,
        keep_hold: bool,
        finish: Option<&restored::Finish<'_>>,
    ) -> Result<Value, Refusal> {
        if let Some(record) = self
            .store
            .read(reference, |tx| broca::at_source(tx.tx, reference))?
        {
            if self
                .session(reference)?
                .is_some_and(|session| session.released.is_some())
            {
                return Err(Refusal::new(
                    "harness_move_committed",
                    "the old chat has already been released",
                    None,
                ));
            }
            self.remove_broca_translation(reference, &record, false)?;
            return Ok(json!({"aborted": true}));
        }
        let (recorded, hold) = self.store.read(reference, |tx| {
            Ok((
                state::at_source(tx.tx, reference)?,
                state::hold_at_source(tx.tx, reference)?,
            ))
        })?;
        let Some((intent, phase, ready)) = recorded else {
            if let Some(cut) = hold.filter(|_| !keep_hold) {
                let returning = self
                    .store
                    .cuts
                    .db
                    .with_conn_fenced(|tx| {
                        tx.execute("DELETE FROM runner_move_cut WHERE cut_id=?1", [&cut])?;
                        restored::finish(finish, self, tx, reference)
                    })
                    .map_err(unavailable)?;
                self.open_after_abort(reference, &cut, returning);
                return Ok(json!({"aborted": true}));
            }
            return Ok(json!({"aborted": false}));
        };
        let _destination = self.send_gate(&intent.destination).await;
        if self.store.read(reference, |tx| {
            state::has_installed_view(tx.tx, &intent.cut_id())
        })? {
            return Err(past_no_return());
        }
        if matches!(phase, Phase::Committed) || self.session(&intent.destination)?.is_some() {
            return Err(Refusal::new(
                "harness_move_committed",
                "scoped harness.host_start consumed the pending import; retry session.adopt",
                None,
            ));
        }
        let files = Files::new(self.move_root()?, &intent, self.move_hosts.as_ref());
        self.remove_translation(
            reference,
            &files,
            &intent,
            ready.as_ref(),
            keep_hold,
            finish,
        )
        .await?;
        Ok(json!({"aborted": true}))
    }

    async fn remove_translation(
        &self,
        reference: &str,
        files: &Files,
        intent: &Intent,
        ready: Option<&Ready>,
        preserve_hold: bool,
        finish: Option<&restored::Finish<'_>>,
    ) -> Result<(), Refusal> {
        let cut = intent.cut_id();
        self.store
            .cuts
            .db
            .with_conn_fenced(|tx| state::stage(tx, intent, Phase::Aborting, ready.cloned()))
            .map_err(unavailable)?;
        if let Some(ready) = ready.filter(|ready| {
            ready.import_may_have_reached_host && intent.direction() == Direction::ToOpenCode
        }) {
            self.move_opencode()?
                .abort_opencode(&opencode_move(intent, ready))
                .await?;
        }
        if intent.direction() == Direction::ToAntigravity {
            self.move_hosts.abort_antigravity(intent.id).await?;
        }
        if intent.direction() == Direction::ToPi {
            files.journal()?;
            // A start that failed can have left a Pi behind that still writes its file, and Pi
            // makes a deleted one anew.
            self.move_hosts
                .settle_pi(self.move_root()?, &intent.destination)
                .await?;
        }
        let staged_cleanup = files.discard(ready.map(|ready| (&ready.journal, &ready.list)));
        if ready.is_some() {
            staged_cleanup?;
        } else if let Err(refusal) = staged_cleanup {
            // Staging is private to this intent. A failed unlink cannot have exposed
            // history or let a future move write over it under another intent's id.
            tracing::warn!(reason = %refusal.message, "could not discard unpublished harness move staging");
        }
        if intent.direction() == Direction::ToPi {
            self.move_hosts
                .forget_pi(self.move_root()?, &intent.destination)
                .map_err(unavailable)?;
        }
        loop {
            let removed = self.store.write(&intent.destination, |tx| tx.tx.execute(
                "DELETE FROM harness_runner_imported_display WHERE session_ref=?1 AND (kind,id) IN
                 (SELECT kind,id FROM harness_runner_imported_display WHERE session_ref=?1 LIMIT 128)", [&intent.destination]))?;
            if removed == 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
        // The result cut counts this move published for its still-unused destination.
        while self
            .store
            .write(&intent.destination, |tx| result_cuts::erase_page(tx))?
            != 0
        {
            tokio::task::yield_now().await;
        }
        let (demoted, returning) = self
            .store
            .cuts
            .db
            .with_conn_fenced(|tx| {
                runner_snapshot::abort(tx, &intent.destination)
                    .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
                left::unjoin(tx, intent)?;
                crate::agent_data::fences::remove(tx, &cut)?;
                let keep = preserve_hold && state::hold_at_source(tx, reference)?.is_some();
                if keep {
                    state::demote(tx, intent)?;
                } else {
                    tx.execute("DELETE FROM runner_move_cut WHERE cut_id=?1", [&cut])?;
                }
                Ok((keep, restored::finish(finish, self, tx, reference)?))
            })
            .map_err(unavailable)?;
        if demoted {
            self.store.cuts.gate.thaw(&cut, [reference]);
        } else {
            self.open_after_abort(reference, &cut, returning);
        }
        Ok(())
    }

    pub(super) fn is_committed_move_freeze(&self, reference: &str) -> Result<bool, super::Error> {
        let Err(crate::agent_data::freeze::Frozen::Moving(cut)) =
            self.store.cuts.gate.check(reference)
        else {
            return Ok(false);
        };
        self.store.read(reference, |tx| {
            Ok(state::release_cut(tx.tx, reference)?.is_some_and(|own| own == cut))
        })
    }
}

fn opencode_move<'a>(intent: &'a Intent, ready: &'a Ready) -> OpenCodeMove<'a> {
    let native = intent.native();
    OpenCodeMove {
        marker: match &ready.after_border {
            Some(after) => after.marker.clone(),
            None => Some(reverse::marker_id(&native)),
        },
        native,
        folder: &intent.folder,
        cut: &ready.cut,
        tail: &ready.tail.mid,
        tail_digest: ready.tail.digest.as_ref(),
        tail_numbers: ready.numbers,
        checkpoint: ready.window_checkpoint(),
        import_may_have_reached_host: ready.import_may_have_reached_host,
    }
}

/// Refuse a translation whose list can't name its messages, whatever they came from.
fn whole(translated: Finished) -> Result<Finished, Refusal> {
    if let Some(mid) = &translated.list.repeated {
        return Err(message_id_repeated(mid));
    }
    translated.list.require_source_before_added()?;
    Ok(translated)
}

pub struct ParkedJournal(pub Arc<dyn super::store::harness_content::HarnessContent>);

impl ParkedJournal {
    pub fn open(
        reference: &str,
        session: &SessionRecord,
        sources: &super::store::harness_content::ContentSources,
    ) -> Result<Self, Refusal> {
        let Some(locator @ super::store::harness_content::ContentLocator::ClaudeCode { .. }) =
            &session.content
        else {
            return Err(unavailable(
                "the parked source's Claude Code journal is not recorded",
            ));
        };
        let reader = sources
            .reader(
                reference,
                locator,
                session.launch.host_text_rules.unwrap_or_default(),
                // Only the names of Antigravity's steps depend on it.
                false,
            )
            .map_err(unavailable)?;
        if reader.leaves_out() {
            reader.leave_out(session.excluded_message_ids.clone());
        }
        Ok(Self(reader))
    }

    pub async fn rows(&self, mids: Vec<String>) -> Result<HashMap<String, Value>, Refusal> {
        if mids.len() > SOURCE_PAGE {
            return Err(unavailable(
                "the journal read exceeds one source index page",
            ));
        }
        let journal = Arc::clone(&self.0);
        tokio::task::spawn_blocking(move || {
            let mids: Vec<_> = mids.iter().map(String::as_str).collect();
            journal
                .transcript_rows(&mids, SOURCE_PAGE_BYTES)
                .map_err(unavailable)
        })
        .await
        .map_err(unavailable)?
    }
}

/// The oldest tool call keeping `reference` busy, as the members of a freeze blocker:
/// a provider call dispatched or held, else a call its host reports running on a run
/// that hasn't ended, else a call its run still waits on.
fn open_call(
    tx: &Connection,
    reference: &str,
) -> rusqlite::Result<Option<Vec<(&'static str, Value)>>> {
    use rusqlite::OptionalExtension;
    let provider = tx
        .query_row(
            "SELECT tool, tool_call_id, changed_at FROM harness_runner_tool_call
             WHERE session_ref=?1 AND state IN ('dispatched','held')
             ORDER BY changed_at, tool_call_id LIMIT 1",
            [reference],
            |row| {
                Ok(vec![
                    ("tool", json!(row.get::<_, String>(0)?)),
                    ("call_id", json!(row.get::<_, String>(1)?)),
                    ("since_ms", json!(row.get::<_, i64>(2)?)),
                ])
            },
        )
        .optional()?;
    if provider.is_some() {
        return Ok(provider);
    }
    let live = tx
        .query_row(
            &format!(
                "SELECT l.run_id, l.tool_call_id, json_extract(l.record,'$.name')
                 FROM harness_runner_live_call l WHERE l.session_ref=?1 AND {}
                 ORDER BY l.native_mid, l.position LIMIT 1",
                crate::runner::store::records::live_call_run_open()
            ),
            [reference],
            |row| {
                Ok(vec![
                    ("run_id", json!(row.get::<_, String>(0)?)),
                    ("call_id", json!(row.get::<_, String>(1)?)),
                    ("tool", json!(row.get::<_, Option<String>>(2)?)),
                ])
            },
        )
        .optional()?;
    if live.is_some() {
        return Ok(live);
    }
    tx.query_row(
        "SELECT run_id, tool_call_id, json_extract(record,'$.name') FROM harness_runner_call
         WHERE session_ref=?1 AND outcome='pending' ORDER BY run_id, slot LIMIT 1",
        [reference],
        |row| {
            Ok(vec![
                ("run_id", json!(row.get::<_, String>(0)?)),
                ("call_id", json!(row.get::<_, String>(1)?)),
                ("tool", json!(row.get::<_, Option<String>>(2)?)),
            ])
        },
    )
    .optional()
}
