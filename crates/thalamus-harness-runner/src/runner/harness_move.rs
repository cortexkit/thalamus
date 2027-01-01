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
    store::message_numbers::Numbers,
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
use move_in::Setup;
use rusqlite::{Connection, Transaction};
use serde::Deserialize;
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
        rides: super::request_rides::ResultRides,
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
            Self::Claude(..) | Self::Pi(_) | Self::OpenCode(_) => true,
            Self::Antigravity(_) => false,
        }
    }

    fn finish(self) -> Result<Finished, Refusal> {
        match self {
            Self::Claude(mut mapping, mut transcript) => {
                for row in mapping.finish() {
                    transcript.push(row).map_err(unavailable)?;
                }
                transcript.finish(None)
            }
            Self::OpenCode(transcript) => transcript.finish(None),
            Self::Antigravity(steps) => steps.finish(None),
            Self::Pi(transcript) => transcript.finish(None),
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

    fn through_refusal(&self, through: &str) -> Option<Refusal> {
        (self.newest.as_deref().unwrap_or_default() != through).then(|| {
            let newest = self.newest.as_deref().unwrap_or("no message");
            Refusal::new(
                "harness_move_newer_message",
                &format!("the fenced source's newest message is {newest}"),
                Some(json!({"newest_mid": self.newest})),
            )
        })
    }

    /// The newest messages stay in use. A stopped turn can leave a prompt without an answer
    /// or an incomplete call; the mapper writes a result for a call that never finished.
    fn tail_refusal(&self, translated: &Finished) -> Option<Refusal> {
        if translated.tail_role == Some(mapping::Role::User) || translated.tail_has_tools {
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
    let prompt = translated.tail_role == Some(mapping::Role::User) && !translated.tail_has_tools;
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
    let no_predecessor = translated
        .list
        .newest
        .as_ref()
        .is_none_or(|last| last.ordinal <= 1);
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
    /// Record a sealed import for a harness fixture, without transferring a package. A fixture
    /// that tests export or archive access goes through the move calls instead.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn test_record_sealed_import(
        &self,
        reference: &str,
        through: &str,
        (direction, name, model): (Direction, &str, &move_in::Model),
        border: &Border,
    ) -> Result<(Head, Intent, Phase, Option<Ready>), Refusal> {
        self.check_target_model(direction, model)?;
        let (hold, new) = self
            .store
            .cuts
            .db
            .with_conn_fenced(|tx| {
                if let Some(hold) = state::hold_at_source(tx, reference)? {
                    return Ok((hold, false));
                }
                let hold = Uuid::new_v4().simple().to_string();
                let refs = source_refs(
                    reference,
                    direction.source().ok_or(rusqlite::Error::InvalidQuery)?,
                )?;
                state::hold(tx, &hold, &refs, reference)?;
                Ok((hold, true))
            })
            .map_err(unavailable)?;
        if new {
            self.store.cuts.gate.hold(&hold, reference)?.committed();
        }
        let recorded = self.freeze_translation_for(
            reference,
            through,
            (direction, name, model),
            border,
            &hold,
            false,
        );
        if recorded.is_err() && new {
            self.store
                .cuts
                .db
                .with_conn_fenced(|tx| {
                    tx.execute("DELETE FROM runner_move_cut WHERE cut_id=?1", [&hold])
                })
                .map_err(unavailable)?;
            self.store.cuts.gate.lift_hold(&hold, reference);
        }
        recorded
    }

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
            return self.remove_broca_translation(reference, &record);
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
        if let Err(error) = files::clean_previews(&root) {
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

    pub fn expire_harness_move_packages(&self) {
        if self.harness_move_root.get().is_some() {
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
    ) -> Result<Target, Refusal> {
        let source = source.into();
        let model = setup.model.open();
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

    /// Stage a same-module import using a package for harnesses whose native rows are not
    /// read directly. The exported border is checked before any destination data is written.
    async fn translate_from(
        &self,
        reference: &str,
        through: &str,
        (direction, name, model): (Direction, &str, &move_in::Model),
        border: &Border,
        import: &Import,
    ) -> Result<Value, Refusal> {
        source_ref(reference)?;
        self.check_target_model(direction, model)?;
        if !self.hosts.contains_key(direction.target()) {
            return Err(disabled_target(direction));
        }
        let destination = route_session_ref(direction.target(), name);
        let packaged = import.package.is_some();
        let _source = self.send_gate(reference).await;
        let (head, recorded, hold, broca_move) = self.store.read(reference, |tx| {
            Ok((
                Head::read_for(tx, direction, packaged)?,
                state::at_source(tx.tx, reference)?.is_some(),
                state::hold_at_source(tx.tx, reference)?,
                broca::at_source(tx.tx, reference)?.is_some(),
            ))
        })?;
        if broca_move {
            return Err(moving());
        }
        head?;
        let hold = hold.ok_or_else(|| {
            if recorded {
                moving()
            } else {
                Refusal::new(
                    "harness_move_not_frozen",
                    "freeze the old chat before translating it",
                    None,
                )
            }
        })?;
        if !recorded {
            self.recover_restored(reference).await?;
            let head = self
                .store
                .snapshot(reference, |tx| Head::read_for(tx, direction, packaged))??;
            self.check_border(reference, &head, border).await?;
            // Observation can normally deliver queued work. Refuse work the store
            // already knows about rather than starting it while taking the cut.
            if let Some(refusal) = self.store.snapshot(reference, |tx| {
                self.busy_translation(tx.tx, reference, Some(&hold), Waiting::MayStay)
            })? {
                return Err(refusal);
            }
            let mut guard = Some(self.lock(reference).await);
            self.observe_locked_at_send(reference, &mut guard).await;
            self.observed(reference)?;
        }
        // Serialize with an in-flight host start before reserving the named destination.
        let _destination = self.send_gate(&destination).await;
        let (head, intent, phase, ready) = self.freeze_translation_for(
            reference,
            through,
            (direction, name, model),
            border,
            &hold,
            packaged,
        )?;
        self.stage_and_publish(
            &Chat::here(reference, &head),
            &intent,
            (phase, ready),
            Some(import),
        )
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
    ) -> Result<Value, Refusal> {
        let files = Files::new(self.move_root()?, intent, self.move_hosts.as_ref());
        let ready = match phase {
            Phase::Pending | Phase::Committed => {
                return app::translation_answer(intent, ready.as_ref());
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
            if refusal.code == "harness_move_destination_not_fresh" {
                let at = chat.recorded_with(intent);
                self.remove_translation(at, &files, intent, Some(&ready), true, None)
                    .await?;
            }
            return Err(refusal);
        }
        files.clear_staging()?;
        app::translation_answer(intent, Some(&ready))
    }

    /// Claude Code's limits for `model`, Anthropic's own or one that a company gateway serves.
    fn claude_target_limits(&self, model: &crate::management::OpenModel) -> Option<(u64, u64)> {
        self.move_hosts
            .claude_limits(&crate::management::OpenModel {
                provider: self.served_provider(&model.provider),
                id: model.id.clone(),
            })
    }

    fn check_target_model(
        &self,
        direction: Direction,
        model: &move_in::Model,
    ) -> Result<(), Refusal> {
        if direction == Direction::ToAntigravity
            && (model.provider != "google"
                || self.move_hosts.antigravity_limits(&model.open()).is_none())
        {
            return Err(Refusal::new(
                "invalid_params",
                "the target must be a Google model whose limits Antigravity reports",
                Some(json!({"field":"model"})),
            ));
        }
        if direction == Direction::ToClaude && self.claude_target_limits(&model.open()).is_none() {
            return Err(Refusal::new(
                "invalid_params",
                "the target must be an Anthropic model whose limits Claude Code reports",
                Some(json!({"field":"model"})),
            ));
        }
        Ok(())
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
            &border::start(),
        )
        .await
    }

    /// Map the active messages into memory and check the resulting sealed list as staging does.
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
        let start = border::start();
        let border = border.unwrap_or(&start);
        self.check_border(reference, &head, border).await?;
        let setup = Setup::of((&head.session).into(), model);
        let target = Target {
            direction,
            id: Uuid::from_u128(7),
            limits: None,
        };
        let floor = self.move_floor(reference, &head.session, border)?;
        let list = self.move_list(
            &Chat::here(reference, &head),
            direction,
            floor,
            spool::Spool::memory(),
            border,
        )?;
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
                border,
            )
            .await?;
        if let Some(refusal) = head.tail_refusal(&translated) {
            return Err(refusal);
        }
        self.collect_moved_sends(reference, &translated.list)?;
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
        Ok((translated, bytes, Some(list)))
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

    #[allow(clippy::too_many_arguments)]
    fn freeze_translation_for(
        &self,
        reference: &str,
        through: &str,
        (direction, name, model): (Direction, &str, &move_in::Model),
        border: &Border,
        hold: &str,
        packaged: bool,
    ) -> Result<(Head, Intent, Phase, Option<Ready>), Refusal> {
        let request = state::ImportKey {
            session_ref: reference,
            to: direction.target(),
            model,
            session_name: name,
            through_mid: Some(through),
        };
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
                    if !state::same_request(tx, intent, &request)? {
                        return Ok(Err(moving()));
                    }
                }
                if let Some(refusal) = head.through_refusal(through) {
                    return Ok(Err(refusal));
                }
                if let Some((intent, phase, ready)) = recorded {
                    if intent.setup.model != *model {
                        return Ok(Err(recorded_model_mismatch()));
                    }
                    // The staged files hold the messages after the recorded border.
                    if intent.border.as_ref() != Some(border) {
                        return Ok(Err(border::mismatch()));
                    }
                    return Ok(Ok((head, intent, phase, ready, None)));
                }
                if let Some(refusal) =
                    self.busy_translation(tx, reference, Some(hold), Waiting::MayStay)?
                {
                    return Ok(Err(refusal));
                }
                let Some(native) = &head.session.launch.native_id else {
                    return Ok(Err(unavailable(
                        "the source has no recorded native session",
                    )));
                };
                let mut intent = match Intent::new(
                    Uuid::parse_str(hold).map_err(|_| rusqlite::Error::InvalidQuery)?,
                    &head.session,
                    direction,
                    Setup::of((&head.session).into(), model),
                    Some(name.to_owned()),
                ) {
                    Ok(intent) => intent,
                    Err(refusal) => return Ok(Err(refusal)),
                };
                intent.border = Some(border.clone());
                if state::destination_held(tx, direction, &intent.destination)? {
                    let mut refusal = destination_held();
                    refusal.code = "harness_move_destination_not_fresh".into();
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
                        if code != "session_moving" {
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
                    std::iter::once((reference, head.session.session.as_str(), native.0.as_str())),
                )?;
                state::begin(tx, &intent, &request)?;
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

    #[cfg(any(test, feature = "test-seams"))]
    pub async fn test_publish_sealed_import(
        &self,
        reference: &str,
        head: &Head,
        intent: &Intent,
        recorded: (Phase, Option<Ready>),
    ) -> Result<Value, Refusal> {
        self.stage_and_publish(&Chat::here(reference, head), intent, recorded, None)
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
            .move_target(intent.direction(), intent.id, chat.leaving, &intent.setup)
            .await?;
        files.prepare()?;
        files.clear_staging()?;
        let messages = spool::Spool::create(&files.spool, deadline).map_err(unavailable)?;
        let border = intent.border.as_ref().ok_or_else(border::required)?;
        let list_facts = import.and_then(|import| import.list.as_ref());
        let floor = match (list_facts, chat.head) {
            (Some(list), _) => list.tag_floor,
            (None, Some(head)) => self.move_floor(reference, &head.session, border)?,
            (None, None) => return Err(calls::package_invalid("invalid_tag_floor")),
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
            self.move_list(chat, intent.direction(), floor, messages, border)?,
            intent.claude_project.as_deref().unwrap_or(&intent.folder),
            self.move_hosts.as_ref(),
        )?;
        let package = import.and_then(|import| import.package.as_ref());
        let (mut translated, complete_exchange) = match package {
            Some(package) => {
                self.map_package(
                    chat,
                    package,
                    (intent.direction(), &intent.setup.model),
                    destination,
                    border,
                )
                .await?
            }
            None => {
                let head = chat
                    .head
                    .ok_or_else(|| unavailable("the other module's package has no messages"))?;
                (
                    self.map_translation(reference, head, destination, border)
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
        let settled = translated
            .after_border
            .as_ref()
            .ok_or_else(|| unavailable("the import has no recorded numbering after its border"))?;
        let (numbers, checkpoint) = (settled.numbers, settled.checkpoint);
        let after_border = AfterBorder {
            border: border.clone(),
            marker: settled.marker.clone(),
            resumes_above: settled.high.max(floor),
        };
        let tail = translated
            .list
            .newest
            .clone()
            .expect("the translated tail was checked");
        if chat.head.is_some() {
            self.collect_moved_sends(reference, &translated.list)?;
        }
        files::persist(file, &files.staged_file)?;
        let staged = self.staged_rows(border, intent.direction(), intent.id, &files.staged_file)?;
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
        let list_info = Some(state::ListInfo {
            messages: sealed.messages.len() as u64,
            bytes: std::fs::metadata(&files.staged_list)
                .map_err(unavailable)?
                .len(),
        });
        crate::private_fs::sync_regular(&files.spool).map_err(unavailable)?;
        if std::time::Instant::now() >= deadline {
            return Err(unavailable("translation exceeded the staging time budget"));
        }
        Ok(Ready {
            journal: files::Seal::record(&files.staged_file, deadline)?,
            list: files::Seal::record(&files.staged_list, deadline)?,
            spool: files::digest(&files.spool, deadline)?,
            after_border: Some(after_border),
            cut: translated
                .cut
                .map_or_else(|| border.mid.clone(), |cut| cut.mid),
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
        border: &Border,
    ) -> Result<u64, Refusal> {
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
        border: &Border,
    ) -> Result<MoveList, Refusal> {
        let signs = self.store.moved_signs()?;
        let list = MoveList::new(floor, messages);
        let (store, reference) = (self.store.clone(), chat.reference.to_owned());
        let lineage = chat.head.map(|head| head.session.lineage.clone());
        let last = border.mid.clone();
        Ok(list.after_border(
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
                signs,
            ),
        ))
    }

    async fn map_translation<W: Write>(
        &self,
        reference: &str,
        head: &Head,
        mut destination: Destination<'_, W>,
        border: &Border,
    ) -> Result<Finished, Refusal> {
        let forward = head.session.harness == OPENCODE2;
        let carry_cuts = destination.carries_cuts();
        let parked = (!forward && (head.session.host.is_none() || head.session.content.is_some()))
            .then(|| ParkedJournal::open(reference, &head.session, &self.store.content))
            .transpose()?;
        let line = self.whole_line(reference, &head.session).await?;
        if let Some(detail) = destination.detail() {
            detail.cut = self
                .view_cut(reference, head, &line)?
                .map_or(0, |(_, number)| number);
        }
        let mut next = self.after_border(reference, head, &line, border)?;
        let mut left = self
            .left_behind(reference, head, &line, border)
            .await?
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
        whole(destination.finish()?)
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

    /// The sealed list supplies display facts. Look up send records only for the messages that
    /// move, without scanning those that stay behind.
    fn collect_moved_sends(&self, reference: &str, list: &MoveList) -> Result<(), Refusal> {
        let detail = list
            .detail
            .as_ref()
            .ok_or_else(|| unavailable("the import has no message origins"))?;
        self.store.read(reference, |tx| {
            list.messages
                .collect_sends_of(tx.tx, reference, &detail.moved)
        })?;
        Ok(())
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
        let after = ready.after_border.as_ref().ok_or_else(border::required)?;
        ready.list.open(&files.staged_list)?;
        let _verified_spool = files::verified(&files.spool, &ready.spool)?;
        let spool = spool::Spool::read(&files.spool).map_err(unavailable)?;
        if !spool.matches(ready, after).map_err(unavailable)? {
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
        let messages = spool.beside().map_err(unavailable)?;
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
                        move_in_tag_floor: Some(after.resumes_above),
                        newest: &newest.mid,
                        ordinal: newest.ordinal,
                        numbers: ready.numbers,
                        border: ready.after_border.clone(),
                        messages: &messages,
                        runs: &[],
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
            self.remove_broca_translation(reference, &record)?;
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
