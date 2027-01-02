//! A session's compaction (`cortexkit-role-compaction`) as the runner runs it on a host
//! that renders each step from a view's render plan (`Host::renders_compaction`).
//!
//! The session's contract entries are mapped from the host's own messages each time they
//! are needed, never stored. [`crate::neutral::session`] keeps the provider state and
//! runs Setup, the notice after each durable write and the ride before each step; this
//! module supplies it the session's facts and entries, and serves the provider's own
//! calls on the session's `compaction-runner/v1` route.
//!
//! Rule ids such as W1.3a or W2.5 name rules of that crate's CONTRACT.md.

use std::collections::{HashMap, HashSet};
use std::sync::Mutex;

use cortexkit_role_compaction::read::Entry;
use cortexkit_role_compaction::setup::ModelRef;

use super::*;

pub use crate::neutral::mapping::{map_numbered_rows, tagged, MapError, RowFacts};
use crate::neutral::session::fill::StepFills;
use crate::neutral::session::mapped::PartSizes;
use crate::neutral::session::timing::span;
use crate::neutral::session::{Facts, MarkerWrite, StepPlan, SurfaceCounts};
use crate::neutral::views::WindowBase;
use crate::runner::store::harness_content::Row;

/// What [`Runner::compaction_part_numbered`] found for a part number.
pub(super) enum PartNumbered {
    /// The message's id and the part's.
    Found(String, String),
    /// No entry holds the number.
    Absent,
    /// The number lies in a stretch of history whose part numbers can't be placed
    /// ([`crate::runner::store::number_unknown`]).
    NumbersUnknown,
    /// The number lies before the window, in messages the fill of old part numbers
    /// hasn't reached yet: asked again, it may be found.
    Filling,
}

/// The text of a compaction marker the runner asks its host for. The model never reads
/// it: requests render from the view, which leaves the marker out.
pub(super) const MARKER_TEXT: &str =
    "Earlier messages of this session are summarised by its compaction provider.";

/// The role a compaction provider declares on the route it opens to the runner.
pub(crate) const COMPACTION_RUNNER_ROLE: &str = "compaction-runner";
pub(crate) const COMPACTION_RUNNER_VERSION: &str = "v1";
/// The ops served on that route.
pub(crate) const COMPACTION_RUNNER_OPS: [&str; 3] = [
    "session.entries",
    "session.apply_view",
    "session.applied_view",
];

/// What a host that sees the request itself tells the step about it
/// ([`Runner::compaction_step_with_thinking_mode`]).
#[derive(Clone, Copy, Debug, Default)]
pub struct RequestFacts<'a> {
    /// The thinking mode the request sends, rather than one inferred from the selected
    /// effort.
    pub thinking: Option<super::ThinkingMode>,
    /// The account the request goes out on, where the host chooses it before the step
    /// ([`super::host::Host::names_request_accounts`]).
    pub account: Option<&'a str>,
    /// The host renders replies that keep their own section signs. A program that was carried
    /// over an update can still run a plugin that takes every sign out.
    pub own_signs: bool,
}

/// What the runner remembers of a session's previous model request. Before each request
/// it decides whether to ask the provider for a fresh view first (a ride): when the model
/// or the tools and system text changed, or the request wouldn't fit. Memory only: after
/// a restart the first request compares with nothing, so it rides only if it won't fit.
#[derive(Clone)]
struct LastRequest {
    model: ModelRef,
    surface: String,
    /// The token counts of the system text and tool definitions it was handed.
    counts: Option<SurfaceCounts>,
    /// A checksum of that system text and those tool definitions ([`surface_checksum`]),
    /// so the next request handed the same ones takes their counts without counting
    /// again.
    counted: Option<[u8; 32]>,
    /// The account it went out on, where the host names it before the step
    /// ([`super::host::Host::names_request_accounts`]).
    account: Option<String>,
}

/// What the runner remembers of each session's model requests ([`Requests`]), and what
/// each session's step in flight has waited on its provider so far
/// ([`waits::StepWaitSlots`]).
#[derive(Default)]
pub struct LastRequests(Mutex<HashMap<String, Requests>>, waits::StepWaitSlots);

/// One session's model requests as the runner remembers them, in memory only.
#[derive(Clone, Default)]
pub(crate) struct Requests {
    /// The previous request's model, surface and counts, for a session the runner
    /// compacts ([`LastRequest`]).
    last: Option<LastRequest>,
    /// The newest request the runner handed its plan to: the session's step answered it
    /// (OpenCode 2, Pi) or the gateway forwarded it (Claude Code). Lost at a restart, so
    /// it never names a request from before one.
    handed: Option<Handed>,
    /// The session's newest reply on a host whose rows name no usage, and the prompt
    /// tokens the provider counted for its request ([`Runner::request_answered`]).
    answered: Option<(String, u64)>,
}

/// A model request the runner handed over: the plan generation the request was built
/// under, and the runner's clock when it released the request to its host or forwarded
/// it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Handed {
    pub generation: u64,
    pub at_ms: u64,
}

/// The reason a host or the runner gave for a step refusal it recorded, beside the
/// refusal (run and code) it was recorded as: a later refusal of the session replaces
/// both.
pub(crate) struct RefusalWhy {
    refusal: StepRefusal,
    why: String,
}

/// The sessions whose notice is being prepared or sent, each with whether its
/// transcript changed again since that notice began. A session has one notice at a time:
/// the writes that come in meanwhile are covered by one more pass once it ends, not by
/// a read of the transcript for each.
#[derive(Default)]
pub struct NoticeRuns(pub Mutex<HashMap<String, bool>>, pub tokio::sync::Notify);

/// How long a notice that failed before reaching the provider waits before it is tried
/// again, the first time; each failure after doubles the wait, up to
/// [`NOTICE_RETRY_MAX`], so a host that stays unreadable isn't read in a loop.
pub(crate) const NOTICE_RETRY_FIRST: std::time::Duration = std::time::Duration::from_secs(1);
pub(crate) const NOTICE_RETRY_MAX: std::time::Duration = std::time::Duration::from_secs(300);

/// A refusal on the `compaction-runner/v1` route, in the contract's own codes.
pub(crate) fn not_permitted(reason: &str) -> Refusal {
    Refusal::new(
        "compaction_not_permitted",
        "the caller is not this session's compaction provider",
        Some(json!({"reason": reason})),
    )
}

fn unavailable(message: impl Into<String>) -> Refusal {
    Refusal::new(super::steps::COMPACTION_UNAVAILABLE, &message.into(), None)
}

/// Whether the module marks parts omitted (the omitted-parts rule of the compaction
/// contract, `cortexkit-role-compaction` W4.12) for sessions of
/// `harness`: OpenCode 2, whose request builder leaves out a cut reply's unrun calls, and
/// either host whose Thalamus plugin or extension leaves out the messages a restart left
/// behind.
pub(super) fn marks_omitted_parts(harness: &str) -> bool {
    harness == crate::runner::host::OPENCODE2 || harness == crate::runner::host::PI
}

/// The view version and location of a host's report that it couldn't render a view
/// (`/oc2/step/render_failed`, `/pi/step/render_failed`): `view_version`, and an optional
/// `edit` of `{mid, part?, field?}` (compaction contract W6.5 `render_failed`). Each id is
/// a non-empty string of at most 1,024 characters without control characters; anything
/// else is `invalid_request`.
pub(crate) fn render_failed_report(
    value: &Value,
) -> Result<(u64, crate::neutral::views::FailedAt), &'static str> {
    let version = value["view_version"].as_u64().ok_or("invalid_request")?;
    let id = |value: &Value| -> Result<Option<String>, &'static str> {
        match value {
            Value::Null => Ok(None),
            Value::String(id)
                if !id.is_empty() && id.len() <= 1024 && !id.chars().any(char::is_control) =>
            {
                Ok(Some(id.clone()))
            }
            _ => Err("invalid_request"),
        }
    };
    let edit = &value["edit"];
    let at = match edit {
        Value::Null => crate::neutral::views::FailedAt::default(),
        Value::Object(_) => crate::neutral::views::FailedAt {
            mid: Some(id(&edit["mid"])?.ok_or("invalid_request")?),
            part: id(&edit["part"])?,
            field: id(&edit["field"])?,
        },
        _ => return Err("invalid_request"),
    };
    Ok((version, at.normalized()))
}

/// The compaction contract's code, from its version 0.4.4, for a read the runner can't
/// answer yet but will: the provider asks again.
pub(crate) const TRANSIENT: &str = "transient";

/// The cause a [`TRANSIENT`] refusal names, from the contract's version 0.4.4, when the
/// part numbers a `session.entries` read needs are still being filled
/// ([`number_fill`]).
pub(crate) const INDEX_FILLING: &str = "index_filling";

/// How long an [`INDEX_FILLING`] refusal tells the provider to wait before it reads again.
/// The runner also sends the session a notice once its part numbers are filled.
const INDEX_FILLING_RETRY_MS: u64 = 5_000;

/// The refusal of a read whose part numbers are still being filled.
fn index_filling() -> Refusal {
    Refusal::new(
        TRANSIENT,
        "the part numbers of the session's messages before its window are still being filled; read again",
        Some(json!({"cause": INDEX_FILLING, "retry_after_ms": INDEX_FILLING_RETRY_MS})),
    )
}

/// The cause a [`TRANSIENT`] refusal names when a read before the window couldn't read
/// what it needs just now: the runner's store or the session's host couldn't be read. The
/// runner tries the read again in the background and sends the session a notice once it
/// can be answered ([`read_retry`]). The contract leaves `transient`'s cause open.
pub(crate) const READ_FAILED: &str = "read_failed";

/// How long a [`READ_FAILED`] refusal tells the provider to wait before it reads again.
pub(crate) const READ_FAILED_RETRY_MS: u64 = 5_000;

/// The cause a [`TRANSIENT`] refusal names when the runner's index and the host's
/// history disagree about a message a read before the window needs. Reading again doesn't
/// cure that; the repair that brings them together tells the provider with its own
/// notice.
pub(crate) const INDEX_MISMATCH: &str = "index_mismatch";

/// How long an [`INDEX_MISMATCH`] refusal tells the provider to wait before it reads
/// again: ten minutes, since only a repair of the session's history can answer it.
const INDEX_MISMATCH_RETRY_MS: u64 = 600_000;

/// The refusal of a read before the window that failed for `why` ([`before::passing`]
/// tells the two kinds apart).
fn read_refused(why: &'static str) -> Refusal {
    let (cause, retry_after_ms) = if before::passing(why) {
        (READ_FAILED, READ_FAILED_RETRY_MS)
    } else {
        (INDEX_MISMATCH, INDEX_MISMATCH_RETRY_MS)
    };
    Refusal::new(
        TRANSIENT,
        &format!("the session's history before its window can't be read now: {why}"),
        Some(json!({"cause": cause, "retry_after_ms": retry_after_ms})),
    )
}

/// The refusal of a read that reaches a stretch of the session's history whose part
/// numbers can't be placed ([`crate::runner::store::number_unknown`]): by the numbers it
/// names (`tags`) when it names some, and without detail when it would return an entry of
/// the stretch to a provider that didn't declare it takes entries without their numbers
/// (compaction contract W5.4). Permanent for the session.
fn numbers_unknown(tags: Option<Vec<u64>>) -> Refusal {
    let refusal = match tags {
        Some(tags) => cortexkit_role_compaction::wire::Refusal::numbers_unknown(tags),
        None => cortexkit_role_compaction::wire::Refusal::new(
            cortexkit_role_compaction::wire::codes::NUMBERS_UNKNOWN,
            "the runner cannot establish the part numbers of entries this read returns",
            None,
        ),
    };
    Refusal::new(&refusal.code, &refusal.message, refusal.detail)
}

impl Runner {
    /// Keep children on the parent's harness unless it can't start them or prefers
    /// another host. Prefer OpenCode 2, then the first eligible host in name order.
    fn child_harness(&self, harness: &str) -> Option<&str> {
        let (own_name, own_host) = self.hosts.get_key_value(harness)?;
        let can_start = own_host.starts_sessions();
        if can_start && !own_host.prefers_off_host_summarizers() {
            return None;
        }
        let can_start_elsewhere =
            |name: &str, host: &dyn host::Host| name != harness && host.starts_sessions();
        self.hosts
            .get_key_value(crate::runner::host::OPENCODE2)
            .filter(|(name, host)| can_start_elsewhere(name, host.as_ref()))
            .or_else(|| {
                self.hosts
                    .iter()
                    .find(|(name, host)| can_start_elsewhere(name, host.as_ref()))
            })
            .map(|(name, _)| name.as_str())
            .or_else(|| can_start.then_some(own_name.as_str()))
    }

    /// The session's provider, preset, model and the model's limits, or `None` when its
    /// plan names no compaction provider.
    ///
    /// The model is the one the session's run runs on: a send may name its run's model,
    /// and the host switches to it for that run, so the model the host reported at launch
    /// would size the run's steps by another model's window, and the step after a switch
    /// would not ask the provider for a fresh view as a model change needs (the
    /// `model_change` ride compares this model with the previous request's). The run
    /// stepping is the oldest one not yet ended: the active run, else the one whose prompt
    /// is going out. With no such run, or one that recorded no model, the host's model.
    pub async fn compaction_facts(
        &self,
        session: &SessionRecord,
    ) -> Result<Option<Facts>, Refusal> {
        Ok(self
            .compaction_facts_with_effort(session)
            .await?
            .map(|(facts, _)| facts))
    }

    async fn compaction_facts_with_effort(
        &self,
        session: &SessionRecord,
    ) -> Result<Option<(Facts, Option<bool>)>, Refusal> {
        let Some(item) = &session.compaction else {
            return Ok(None);
        };
        let reference =
            cortexkit_role_llm_runner::session_ref(&cortexkit_role_llm_runner::SessionIdentity {
                runner: crate::MODULE_ID,
                harness: &session.harness,
                session: &session.session,
            });
        // Get the model and its fact from the same run, before asking the host for
        // limits. A run ending during that wait must not give this step another fact.
        let super::RequestRoute {
            model,
            effort_change_cache,
            run_id,
        } = self
            .request_route(&reference, session)
            .map_err(|error| unavailable(format!("the session's runs are unreadable: {error}")))?;
        // The floor the session's views are checked under, and the one Setup names, which
        // is that floor only while the history holds its entry
        // ([`super::signed_floor::reported`]); a step reads both again with its catch-up
        // ([`Runner::render_floor`]).
        let lineage = session.lineage.clone();
        let (signed_floor, reported_floor, unknown_through, routed_limits) = self
            .store
            .read(&reference, |tx| {
                let floor = tx.signed_floor()?;
                let reported = super::signed_floor::reported(tx, &lineage, floor.clone())?;
                let unknown =
                    super::store::number_unknown::unknown_through(&tx.numbers_unknown(&lineage)?);
                let run = run_id
                    .as_deref()
                    .map(|id| tx.run_state::<super::RunRecord>(id))
                    .transpose()?
                    .flatten();
                let routed = super::run_params::routed_limits(tx, session, run.as_ref())?;
                Ok((floor, reported, unknown, routed))
            })
            .map_err(|error| {
                unavailable(format!("the session's signed floor is unreadable: {error}"))
            })?;
        let model = model.ok_or_else(|| unavailable("the session has no model"))?;
        let serving_facts = self.request_serving_facts(
            &reference,
            session,
            run_id.as_deref(),
            Some((&model.provider, &model.model)),
        );
        let (preserved_reasoning, media) = (
            serving_facts.and_then(|facts| facts.preserved_reasoning),
            serving_facts.and_then(|facts| facts.media.request.clone()),
        );
        let host_model = crate::management::OpenModel {
            provider: model.provider.clone(),
            id: model.model.clone(),
        };
        let handle = session
            .host
            .as_ref()
            .ok_or_else(|| unavailable("the session's host isn't running"))?;
        let caller_cap = super::run_params::of_session(&session.frozen).max_output_tokens;
        let exact_output = routed_limits.exact_output(caller_cap);
        let host_limits = if routed_limits.context_tokens.is_none() || exact_output.is_none() {
            self.host_for(session)?
                .model_limits(&session.key, &handle.id, &host_model)
                .await
                .map_err(|error| {
                    unavailable(format!("the host's model limits are unreadable: {error}"))
                })?
        } else {
            None
        };
        let missing = || unavailable("the host doesn't report the model's limits");
        let context_window = routed_limits
            .context_tokens
            .or(host_limits.map(|(window, _)| window))
            .ok_or_else(missing)?;
        let output_reserve = match exact_output {
            Some(output) => output,
            None => output_reserve(
                context_window,
                host_limits
                    .and_then(|(_, output)| output)
                    .ok_or_else(missing)?,
            ),
        };
        // Only a provider whose auth plugin reports its cache touches gives the runner a
        // clock that can prove the cache expired (`cache_policy`).
        let detects_cache_expiry = self.lists_cache_provider(&session.harness, &model.provider);
        let detects_account_change = self.host_for(session)?.names_request_accounts();
        let host_can_compact = self.host_for(session)?.can_compact(&handle.id);
        let child_harness = self.child_harness(&session.harness).map(str::to_owned);
        Ok(Some((
            Facts {
                harness: session.harness.clone(),
                // Summaries of a person's own chat are written by the app, without a chat for them.
                child_sessions_available: self.mode == super::RunnerMode::Personal
                    || self.host_for(session)?.starts_sessions()
                    || child_harness.is_some(),
                provider: item.provider.clone(),
                preset: item.preset.clone(),
                model,
                preserved_reasoning,
                media,
                context_window,
                output_reserve,
                surface: None,
                notes_tokens: None,
                fills: Default::default(),
                detects_cache_expiry,
                detects_account_change,
                child_harness,
                host_can_compact,
                requests_follow_setup: self.mode == super::RunnerMode::Personal,
                signed_floor,
                reported_floor,
                unknown_through,
                signs_after: session.signs_after,
            },
            effort_change_cache,
        )))
    }

    /// The session's contract entries, numbered, and how they were read, as the session's
    /// next model request renders them: the window after its applied view's cut
    /// ([`crate::neutral::views::WindowBase`]) when it has one, else every finished message
    /// on its active path ([`Read::Render`]), mapped from the host's own store by that
    /// harness's mapping (`crate::neutral::opencode2`, `crate::neutral::pi`).
    pub async fn compaction_entries(
        &self,
        session_ref: &str,
        session: &SessionRecord,
    ) -> Result<(Vec<Entry>, Option<WindowBase>), Refusal> {
        self.compaction_entries_as(session_ref, session, Read::Render)
            .await
    }

    /// The session's numbered entries stored before message `mid`, as the runner numbers
    /// them now ([`Self::compaction_entries`]); none when `mid` isn't among them.
    pub(super) async fn compaction_entries_before(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        mid: &str,
    ) -> Result<Vec<Entry>, Refusal> {
        let (mut entries, _) = self.compaction_entries(session_ref, session).await?;
        let before = entries
            .iter()
            .position(|entry| entry.mid == mid)
            .unwrap_or(0);
        entries.truncate(before);
        Ok(entries)
    }

    /// The message and part holding part number `tag`, found as a provider's read by that
    /// number finds them (`select: {by: "tags"}`): among the window's entries after the
    /// applied view's cut, else through the runner's index before that cut, reading only
    /// the message that holds it. A session is never read from its start for it.
    pub(super) async fn compaction_part_numbered(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        tag: u64,
    ) -> Result<PartNumbered, Refusal> {
        let held = |entries: &[Entry]| {
            entries.iter().find_map(|entry| {
                entry
                    .parts
                    .iter()
                    .find(|part| part.tag == Some(tag))
                    .map(|part| PartNumbered::Found(entry.mid.clone(), part.id.clone()))
            })
        };
        let (rows, entries, window) = self
            .compaction_transcript_as(session_ref, session, Read::Render)
            .await?;
        if let Some(found) = held(&entries) {
            return Ok(found);
        }
        let (Some(base), Some(compaction)) = (window, self.compaction()) else {
            return Ok(PartNumbered::Absent);
        };
        let beside = before::Window {
            entries: &entries,
            rows: &rows,
            base: &base,
        };
        let declared = compaction.sessions.numbers_unknown_declared(session_ref);
        let params =
            serde_json::json!({"select": {"by": "tags", "tags": [tag]}, "detail": "compact"});
        match self
            .read_before_window(session_ref, session, &params, &beside, declared)
            .await
        {
            Ok(read) => Ok(held(&read.entries).unwrap_or(PartNumbered::Absent)),
            Err(before::NotRead::NumbersUnknown { .. }) => Ok(PartNumbered::NumbersUnknown),
            Err(before::NotRead::Filling) => Ok(PartNumbered::Filling),
            Err(before::NotRead::Failed(why)) => {
                tracing::warn!(target: "compaction", session = %session_ref, tag, reason = %why,
                    "a part number before the window couldn't be looked up");
                Ok(PartNumbered::Absent)
            }
            Err(before::NotRead::Sealed(refusal)) => Err(refusal),
            Err(before::NotRead::Invalid(refusal)) => {
                tracing::warn!(target: "compaction", session = %session_ref, tag,
                    reason = %refusal.message,
                    "a part number before the window couldn't be looked up");
                Ok(PartNumbered::Absent)
            }
        }
    }

    /// [`Self::compaction_entries`], read as `read` says.
    async fn compaction_entries_as(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        read: Read<'_>,
    ) -> Result<(Vec<Entry>, Option<WindowBase>), Refusal> {
        let (_, entries, window) = self
            .compaction_transcript_as(session_ref, session, read)
            .await?;
        Ok((entries, window))
    }

    /// [`Self::compaction_entries`], with the size of each entry's parts when the
    /// entries come from the session's kept window ([`mapped::PartSizes`]), and the fill
    /// of the steps among them whose usage isn't how full the window was ([`Self::step_fills`]).
    async fn compaction_entries_sized(
        &self,
        session_ref: &str,
        session: &SessionRecord,
    ) -> Result<(Vec<Entry>, Option<WindowBase>, Option<PartSizes>, StepFills), Refusal> {
        let read = Box::pin(self.compaction_read(session_ref, session, Read::Render)).await?;
        let fills = self.step_fills(session_ref, &session.harness, &read.rows);
        Ok((read.entries, read.window, read.sizes, fills))
    }

    /// The host's stored messages of the session, oldest first, its numbered entries,
    /// and how both were read. A step reads only the window after the applied view's
    /// cut, so its work follows what the view keeps, not the session's whole history.
    /// Before a session's first cut, its window starts at the session's start. Once a cut
    /// exists no read starts at the session's start: an earlier view cut reopens only the
    /// window after it, and a cut gone from the session's path drops its views
    /// ([`gone`]).
    pub async fn compaction_transcript(
        &self,
        session_ref: &str,
        session: &SessionRecord,
    ) -> Result<(Vec<Row>, Vec<Entry>, Option<WindowBase>), Refusal> {
        self.compaction_transcript_as(session_ref, session, Read::Window(None))
            .await
    }

    /// [`Self::compaction_transcript`], read as `read` says.
    async fn compaction_transcript_as(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        read: Read<'_>,
    ) -> Result<(Vec<Row>, Vec<Entry>, Option<WindowBase>), Refusal> {
        // Boxed here and in `compaction_entries_sized`, so a caller's future doesn't hold
        // the read's, which is large in a debug build, where some callers already run
        // deep in a test's stack.
        let read = Box::pin(self.compaction_read(session_ref, session, read)).await?;
        Ok((read.rows, read.entries, read.window))
    }

    /// [`Self::compaction_transcript_as`], with the sizes kept with the window's entries.
    /// A read that drops a view no longer fitting the session's history ([`gone`]) reads
    /// again under what is left; each drop removes what caused it, so a few passes settle.
    async fn compaction_read(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        read: Read<'_>,
    ) -> Result<TranscriptRead, Refusal> {
        for _ in 0..4 {
            if let Pass::Read(read) = Box::pin(self.read_pass(session_ref, session, read)).await? {
                return Ok(read);
            }
        }
        Err(unavailable(
            "the session's views kept changing while its window was read",
        ))
    }

    /// One read of the session's window ([`Self::compaction_read`]). With a stored window,
    /// it starts there, or at an earlier cut a view still holds, read by id. Without one, a
    /// window can still start at a view's cut, found without reading the session from its
    /// start ([`Self::derived_window`]): the cut `read` names, else the applied or pending
    /// view's. A session with none of those starts after its anchor
    /// ([`crate::neutral::views::Views::anchor`]) or a move's cut, and otherwise at its
    /// start with checkpoint zero, as does a step's render of a session that no move or
    /// written marker cut: with no view, its request carries the whole history.
    async fn read_pass(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        read: Read<'_>,
    ) -> Result<Pass, Refusal> {
        let reading = span("window_state");
        let views = match self.compaction() {
            Some(compaction) => compaction
                .sessions
                .views(session_ref)
                .map_err(unavailable)?,
            None => Default::default(),
        };
        drop(reading);
        let (render, asked) = match read {
            Read::Render => (true, None),
            Read::Window(cut) => (false, cut.map(str::to_owned)),
        };
        let cut_of = |view: Option<&cortexkit_role_compaction::view::View>| {
            view.and_then(crate::neutral::views::cut_through).cloned()
        };
        let (applied_cut, pending_cut) = (cut_of(views.rendered()), cut_of(views.pending.as_ref()));
        let held =
            |mid: &str| applied_cut.as_deref() == Some(mid) || pending_cut.as_deref() == Some(mid);
        let mut unindexed = Vec::new();
        let mut found = None;
        if let Some(base) = &views.base {
            let mut cuts: Vec<String> = [applied_cut.clone(), pending_cut.clone(), asked.clone()]
                .into_iter()
                .flatten()
                .collect();
            cuts.sort();
            cuts.dedup();
            cuts.retain(|cut| *cut != base.through);
            // Only a cut other than the window's own is placed, so a step under its
            // window's own view asks nothing more of the index or the host.
            let line = if cuts.is_empty() {
                None
            } else {
                Some(self.whole_line(session_ref, session).await?)
            };
            let candidates = self
                .store
                .read(session_ref, |tx| {
                    cuts.iter()
                        .map(|cut| {
                            // A message a restart left behind is no cut the index can
                            // reopen a window at: it stays with the ordinary window.
                            let ordinal = match (&line, tx.entry_ordinal(&session.lineage, cut)?) {
                                (Some(line), Some(at)) => line.mapped(at),
                                (_, None) => views.window_at_border(cut).map(|base| base.ordinal),
                                _ => None,
                            };
                            Ok((cut.clone(), ordinal))
                        })
                        .collect::<rusqlite::Result<Vec<_>>>()
                })
                .map_err(|error| unavailable(format!("the runner store is unreadable: {error}")))?;
            let mut earliest = None;
            for (mid, ordinal) in candidates {
                let Some(ordinal) = ordinal else {
                    // A newly accepted view can name a later message intake has not
                    // indexed yet. The ordinary window can still hold and answer it.
                    unindexed.push(mid);
                    continue;
                };
                if ordinal < base.ordinal && earliest.as_ref().is_none_or(|(at, _)| ordinal < *at) {
                    earliest = Some((ordinal, mid));
                }
            }
            if let Some((_, mid)) = earliest {
                match self.earlier_view_window(session_ref, session, &mid).await {
                    Ok(Some((rows, entries, base))) => {
                        found = Some(Found::Mapped(rows, entries, base))
                    }
                    Ok(None) if held(&mid) => {
                        self.drop_gone(session_ref, session, &mid, &views).await?;
                        return Ok(Pass::Again);
                    }
                    // The view handed over cuts at a message the host no longer holds on
                    // the session's path, or in history whose part numbers can't be
                    // placed: the window answers, and the view is refused.
                    Ok(None) => {}
                    Err(before::NotRead::NumbersUnknown { .. }) if !held(&mid) => {}
                    Err(why) => return Err(self.view_read_refused(session_ref, &[mid], why)),
                }
            }
            if found.is_none() {
                let read = self
                    .host_rows(session_ref, session, Some(&base.through))
                    .await?;
                // An undo of every message after the border leaves such a window empty, where
                // another cut would be gone from the host. The chat goes on with its next message.
                if views.window_at_border(&base.through).is_some()
                    && read.as_ref().is_none_or(|rows| rows.is_empty())
                {
                    if let Some(refusal) =
                        self.undone_past_border(session_ref, views.border.as_ref())?
                    {
                        return Err(refusal);
                    }
                }
                match read {
                    Some(rows) => found = Some(Found::Rows(rows, Some(base.clone()))),
                    None if !unindexed.is_empty() => {
                        return Err(self.unindexed_refused(session_ref, &unindexed))
                    }
                    None => {
                        self.drop_gone(session_ref, session, &base.through, &views)
                            .await?;
                        return Ok(Pass::Again);
                    }
                }
            }
        } else if let Some(cut) = asked.or(applied_cut.clone()).or(pending_cut.clone()) {
            // A session no applied cut has reached yet has its whole history as its
            // window: a view handed over or waiting that the window after its own cut
            // can't be read for is checked over that.
            let never_cut = applied_cut.is_none()
                && views.anchor.is_none()
                && views.moved.is_none()
                && views.marker.is_none();
            match self
                .derived_window(session_ref, session, &cut, &views)
                .await
            {
                Ok(Some((rows, entries, base))) => found = Some(Found::Mapped(rows, entries, base)),
                Ok(None) if held(&cut) => {
                    self.drop_gone(session_ref, session, &cut, &views).await?;
                    return Ok(Pass::Again);
                }
                Ok(None) => {}
                Err(_) if never_cut => {}
                Err(refusal) => return Err(refusal),
            }
        }
        if found.is_none() {
            let cut_history = views.moved.is_some()
                || views.host_compacted.is_some()
                || views.marker.as_ref().is_some_and(|marker| marker.written);
            let anchor = views.anchor.clone().filter(|_| cut_history || !render);
            found = Some(if let Some(anchor) = anchor {
                let read = match views.moved.as_ref().filter(|moved| moved.through == anchor) {
                    Some(moved) => {
                        self.moved_cut_window(session_ref, session, &anchor, moved.checkpoint)
                            .await?
                    }
                    None => self
                        .earlier_view_window(session_ref, session, &anchor)
                        .await
                        .map_err(|why| {
                            self.view_read_refused(session_ref, std::slice::from_ref(&anchor), why)
                        })?,
                };
                let Some((rows, entries, base)) = read else {
                    self.drop_gone(session_ref, session, &anchor, &views)
                        .await?;
                    return Ok(Pass::Again);
                };
                Found::Mapped(rows, entries, base)
            } else if let Some(moved) = &views.moved {
                // After an undo drops a moved session's view, its remaining messages
                // still use the move's checkpoint: they are read after the move's cut.
                let Some((rows, entries, base)) = self
                    .moved_cut_window(session_ref, session, &moved.through, moved.checkpoint)
                    .await?
                else {
                    return Err(self
                        .undone_past_border(session_ref, views.border.as_ref())?
                        .unwrap_or_else(|| {
                            unavailable("a moved session's own cut is no longer on its path")
                        }));
                };
                Found::Mapped(rows, entries, base)
            } else {
                // Before the first cut the window starts at the session's start. Its
                // mapped entries are kept too, as for any window.
                let rows = self
                    .host_rows(session_ref, session, None)
                    .await?
                    .unwrap_or_default();
                if rows.is_empty() {
                    if let Some(refusal) =
                        self.undone_past_border(session_ref, views.border.as_ref())?
                    {
                        return Err(refusal);
                    }
                }
                // A session with sealed history starts after its border: a read that asks
                // for more finds those messages in the sealed files, not nowhere.
                Found::Rows(rows, views.border_window())
            });
        }
        let (rows, mut entries, window, mut sizes) =
            match found.expect("every branch finds a window") {
                Found::Rows(rows, base) => {
                    let (entries, sizes) = self
                        .map_window(
                            session_ref,
                            session,
                            &rows,
                            base.as_ref(),
                            views.applied_name(),
                        )
                        .await?;
                    (rows, entries, base, sizes)
                }
                Found::Mapped(rows, entries, base) => (rows, entries, Some(base), None),
            };
        if self
            .settle_omitted_parts(session_ref, session, &rows, &mut entries, window.as_ref())
            .await?
        {
            sizes = None;
        }
        if let Some(base) = &window {
            let checking = span("outside");
            let outside = views.reaches_outside(&entries, Some(base));
            drop(checking);
            if outside {
                if !unindexed.is_empty() {
                    return Err(self.unindexed_refused(session_ref, &unindexed));
                }
                if self
                    .drop_outside(session_ref, session, &views, &entries, base)
                    .await?
                {
                    return Ok(Pass::Again);
                }
            }
        }
        self.check_message_numbers(session_ref, session, &entries, true);
        Ok(Pass::Read(TranscriptRead {
            rows,
            entries,
            window,
            sizes,
        }))
    }

    /// The refusal of a read whose views name cuts the runner's index holds nowhere yet
    /// (`index_mismatch`): intake may still take them in.
    fn unindexed_refused(&self, session_ref: &str, mids: &[String]) -> Refusal {
        self.view_read_refused(
            session_ref,
            mids,
            before::NotRead::Failed(
                "the read names a message the index holds nowhere before the cut",
            ),
        )
    }

    fn view_read_refused(
        &self,
        session_ref: &str,
        mids: &[String],
        why: before::NotRead,
    ) -> Refusal {
        let params = json!({"select": {"by": "mids", "mids": mids}, "detail": "full"});
        let selection = crate::neutral::serve::selection(
            cortexkit_role_compaction::ops::SESSION_ENTRIES,
            &params,
        );
        match why {
            before::NotRead::Failed(why) => self.read_failed(session_ref, &selection, why, &params),
            before::NotRead::Filling => {
                tracing::info!(target: "compaction", session = session_ref,
                    "a view before the window was refused: its part numbers are still being filled");
                self.number_fill_refused(session_ref);
                index_filling()
            }
            before::NotRead::NumbersUnknown { tags } => {
                tracing::info!(target: "compaction", session = session_ref,
                    "a view before the window was refused: its part numbers can't be placed");
                numbers_unknown(tags)
            }
            before::NotRead::Sealed(refusal) => refusal,
            before::NotRead::Invalid(refusal) => {
                Refusal::new(&refusal.code, &refusal.message, refusal.detail)
            }
        }
    }

    /// The refusal of `view` when the host compacted the session by itself and the view
    /// doesn't reach behind that. The index alone says where both stand.
    async fn cuts_before_host_compaction(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        view: &cortexkit_role_compaction::view::View,
    ) -> Result<Option<cortexkit_role_compaction::view::ViewRefusal>, Refusal> {
        let Some(compaction) = self.compaction() else {
            return Ok(None);
        };
        let views = compaction
            .sessions
            .views(session_ref)
            .map_err(unavailable)?;
        let Some(compacted) = views
            .host_compacted
            .as_ref()
            .filter(|_| views.left_to_host.is_none())
        else {
            return Ok(None);
        };
        let short = match crate::neutral::views::cut_through(view) {
            None => true,
            Some(cut) => {
                let line = self.whole_line(session_ref, session).await?;
                self.indexed_ordinal(session_ref, session, &line, cut)?
                    .is_some_and(|cut| cut < compacted.through.ordinal)
            }
        };
        Ok(short.then(|| crate::neutral::views::cut_before_host_compaction(compacted)))
    }

    /// The host's requests start with its own compaction: its message `marker` replaces every
    /// message up to `through`. `None` when no such compaction stands any more.
    pub(super) async fn host_compacted(
        &self,
        session_ref: &str,
        now: Option<(String, String)>,
    ) -> Result<(), Refusal> {
        let (Some(session), Some(compaction)) = (self.session(session_ref)?, self.compaction())
        else {
            return Ok(());
        };
        let views = compaction
            .sessions
            .views(session_ref)
            .map_err(unavailable)?;
        let held = views.host_compacted.as_ref();
        let same = |(marker, through): &(String, String)| {
            held.is_some_and(|held| held.marker == *marker && held.through.mid == *through)
        };
        if now.as_ref().map_or(held.is_none(), same) {
            return Ok(());
        }
        let mut reached = Vec::new();
        let now = match now {
            None => None,
            Some((marker, through)) => {
                let (entry, _) = self
                    .entry_with_results(session_ref, &session, &through)
                    .await?
                    .ok_or_else(|| {
                        unavailable(
                            "the last message before the host's own compaction can't be read",
                        )
                    })?;
                let line = self.whole_line(session_ref, &session).await?;
                for view in [&views.applied, &views.pending].into_iter().flatten() {
                    let Some(cut) = crate::neutral::views::cut_through(view) else {
                        continue;
                    };
                    let at = self.indexed_ordinal(session_ref, &session, &line, cut)?;
                    if at.is_some_and(|at| at >= entry.ordinal) {
                        reached.push(cut.clone());
                    }
                }
                Some(crate::neutral::views::HostCompacted {
                    marker,
                    through: cortexkit_role_compaction::read::Cursor::new(
                        entry.ordinal,
                        entry.mid,
                        entry.digest,
                    ),
                })
            }
        };
        tracing::info!(target: "compaction", session = session_ref,
            through = now.as_ref().map(|now| now.through.ordinal),
            "the host's own compaction of the session changed");
        compaction
            .sessions
            .host_compacted(session_ref, now, &reached)
            .await
            .map_err(unavailable)?;
        if let Some(runner) = self.self_ref.upgrade() {
            runner.compaction_wrote(session_ref);
        }
        Ok(())
    }

    /// The answer of `session.apply_view` refusing view `version` for `refusal`: not
    /// stored, and the views in force stay.
    fn view_refused_answer(
        &self,
        session_ref: &str,
        version: u64,
        refusal: cortexkit_role_compaction::view::ViewRefusal,
    ) -> Value {
        tracing::warn!(target: "compaction", session = session_ref, version,
            refusal = ?refusal, when = "apply_view",
            "refused a compaction view the provider handed over; its answer says why");
        json!({"answer": "refused", "refusal": refusal})
    }

    /// The window after a moved session's cut, numbered from its provider's
    /// `checkpoint`, with the cut's ordinal from the runner's own index: the entries its
    /// first view is checked over, and the window it reads once its view is gone. `None`
    /// when the host no longer holds the cut on the session's path; refused
    /// `index_mismatch` when the index doesn't hold it, or numbers the window's messages
    /// otherwise than the host's history does.
    async fn moved_cut_window(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        through: &str,
        checkpoint: u64,
    ) -> Result<Option<(Vec<Row>, Vec<Entry>, WindowBase)>, Refusal> {
        let line = self.whole_line(session_ref, session).await?;
        let ordinal = self.indexed_ordinal(session_ref, session, &line, through)?;
        let Some(rows) = self.host_rows(session_ref, session, Some(through)).await? else {
            return Ok(None);
        };
        let Some(ordinal) = ordinal else {
            return Err(self.unindexed_refused(session_ref, &[through.to_owned()]));
        };
        let base = WindowBase {
            through: through.to_owned(),
            ordinal,
            checkpoint,
        };
        let entries = self
            .map_rows(session_ref, session, &rows, Some(&base))
            .await?;
        if !self.index_agrees(session_ref, session, &line, &entries)? {
            return Err(self.disagreeing_refused(session_ref, through));
        }
        Ok(Some((rows, entries, base)))
    }

    /// The refusal of a window whose messages the runner's index numbers otherwise than
    /// the host's history does (`index_mismatch`).
    fn disagreeing_refused(&self, session_ref: &str, through: &str) -> Refusal {
        self.view_read_refused(
            session_ref,
            &[through.to_owned()],
            before::NotRead::Failed(
                "the index numbers the window's messages otherwise than the host's history does",
            ),
        )
    }

    /// Whether the runner's index gives the newest of `entries`, a window's, the
    /// ordinals the window does on the session's `line`: less the entries the runner
    /// wrote itself before each, plus the messages a restart left behind before each
    /// ([`Self::indexed_ordinal`]). A message the index doesn't hold yet isn't compared.
    fn index_agrees(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        line: &before::Line,
        entries: &[Entry],
    ) -> Result<bool, Refusal> {
        let newest: Vec<(String, u64)> = entries
            .iter()
            .rev()
            .take(3)
            .map(|entry| (entry.mid.clone(), entry.ordinal))
            .collect();
        let indexed = newest
            .iter()
            .map(|(mid, _)| self.indexed_ordinal(session_ref, session, line, mid))
            .collect::<Result<Vec<_>, Refusal>>()?;
        Ok(!newest
            .iter()
            .zip(&indexed)
            .any(|((_, mapped), stored)| stored.is_some_and(|stored| stored != *mapped)))
    }

    /// Every message of the session, mapped and numbered from its first: what a test
    /// compares the entries a read gives with. No runner path reads a session this way
    /// once it has a cut.
    #[cfg(any(test, feature = "test-seams"))]
    pub async fn whole_transcript(
        &self,
        session_ref: &str,
        session: &SessionRecord,
    ) -> Result<(Vec<Row>, Vec<Entry>, Option<WindowBase>), Refusal> {
        let rows = self
            .host_rows(session_ref, session, None)
            .await?
            .unwrap_or_default();
        let entries = self.map_rows(session_ref, session, &rows, None).await?;
        Ok((rows, entries, None))
    }

    /// The window after `through` for a session that holds no window yet, found without
    /// reading the session from its start. Its ordinal is the cut's in the runner's own
    /// index. Its checkpoint, the highest part number up to the cut, is the provider's
    /// for a moved session's own cut ([`Self::moved_cut_window`]); otherwise it is read
    /// from the part numbers earlier requests showed, which before a session's first view
    /// are all of them, and where those don't prove it, from the runner's numbers table,
    /// with the cut read by id ([`Self::earlier_view_window`]). `None` when the host no
    /// longer holds the cut on the session's path. Refused `index_mismatch` when the index
    /// doesn't hold the cut, or numbers the window's messages otherwise than the host's
    /// history does.
    async fn derived_window(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        through: &str,
        views: &crate::neutral::views::Views,
    ) -> Result<Option<(Vec<Row>, Vec<Entry>, WindowBase)>, Refusal> {
        if let Some(moved) = views
            .moved
            .as_ref()
            .filter(|moved| moved.through == through)
        {
            return self
                .moved_cut_window(session_ref, session, through, moved.checkpoint)
                .await;
        }
        let Some(compaction) = self.compaction() else {
            return Ok(None);
        };
        if views.window_at_border(through).is_some() {
            return self
                .earlier_view_window(session_ref, session, through)
                .await
                .map_err(|why| self.view_read_refused(session_ref, &[through.to_owned()], why));
        }
        let line = self.whole_line(session_ref, session).await?;
        let ordinal = self.indexed_ordinal(session_ref, session, &line, through)?;
        let Some(rows) = self.host_rows(session_ref, session, Some(through)).await? else {
            return Ok(None);
        };
        let Some(ordinal) = ordinal else {
            return Err(self.unindexed_refused(session_ref, &[through.to_owned()]));
        };
        let mut base = WindowBase {
            through: through.to_owned(),
            ordinal,
            checkpoint: 0,
        };
        let mut entries = self
            .map_rows(session_ref, session, &rows, Some(&base))
            .await?;
        // The index numbers the messages after the cut as the window does.
        if !self.index_agrees(session_ref, session, &line, &entries)? {
            return Err(self.disagreeing_refused(session_ref, through));
        }
        let shown = |mid: &str| {
            compaction
                .sessions
                .shown_numbers(session_ref, mid)
                .map_err(unavailable)
        };
        let checkpoint = match entries.iter().find(|entry| tagged(entry).is_some()) {
            Some(first) => match shown(&first.mid)? {
                Some((low, _)) if low > 0 => Some(low - 1),
                _ => None,
            },
            None => shown(through)?.map(|(_, high)| high),
        };
        // Every message after the cut that a request showed keeps the numbers it was
        // shown under.
        let proven = match checkpoint {
            Some(checkpoint) => {
                base.checkpoint = checkpoint;
                crate::neutral::number(base.checkpoint, &mut entries);
                let mut agree = true;
                for entry in &entries {
                    if let (Some(numbers), Some(recorded)) = (tagged(entry), shown(&entry.mid)?) {
                        agree &= numbers == recorded;
                    }
                }
                agree
            }
            None => false,
        };
        if proven {
            return Ok(Some((rows, entries, base)));
        }
        // What requests showed doesn't prove the numbers: the numbers table gives them,
        // or the read is refused as that table refuses it.
        drop(rows);
        self.earlier_view_window(session_ref, session, through)
            .await
            .map_err(|why| self.view_read_refused(session_ref, &[through.to_owned()], why))
    }

    /// The session's finished messages after message `after` on its active path (all of
    /// them when `after` is `None`), from the host, or from the harness's store for a
    /// host that doesn't list its transcript (Pi, whose extension hands entries over as
    /// they finish). `None` when `after` isn't on the path any more.
    pub async fn host_rows(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        after: Option<&str>,
    ) -> Result<Option<Vec<Row>>, Refusal> {
        let host = self.host_for(session)?;
        let handle = session
            .host
            .as_ref()
            .ok_or_else(|| unavailable("the session's host isn't running"))?;
        // After the border means from the host's first message on.
        let after = match after {
            Some(mid) if self.border_window(session_ref, mid)?.is_some() => None,
            after => after,
        };
        let _span = span("host_read");
        #[cfg(any(test, feature = "test-seams"))]
        self.transcript_reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        #[cfg(any(test, feature = "test-seams"))]
        if after.is_none() {
            self.transcript_reads_from_start
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        let rows = match host.transcript_after(&session.key, &handle.id, after).await {
            Ok(rows) => Ok(rows),
            // A host that answers only for the chats in its memory has nothing of an idle one. Its
            // finished messages are all written, and the harness's store has them.
            Err(
                thalamus_harness::read_surface::ReadError::Unsupported
                | thalamus_harness::read_surface::ReadError::SessionGone,
            ) => {
                let reader = self
                    .store
                    .read(session_ref, |tx| tx.content_reader())
                    .map_err(|error| {
                        unavailable(format!("the harness store is unreadable: {error}"))
                    })?;
                let after = after.map(str::to_owned);
                tokio::task::spawn_blocking(move || reader.transcript_after(after.as_deref()))
                    .await
                    .map_err(|error| unavailable(format!("the transcript read failed: {error}")))?
                    .map_err(unavailable)
            }
            Err(error) => Err(unavailable(format!(
                "the host's transcript is unreadable: {error:?}"
            ))),
        };
        // What a stop left out, such as a run's unfinished reply, is no part of the chat: it
        // takes no ordinal and no part number, so it goes before anything counts these rows.
        let rows = rows?.map(|mut rows| {
            if !session.stopped_message_ids.is_empty() {
                rows.retain(|row| {
                    !row["id"]
                        .as_str()
                        .is_some_and(|id| session.stopped_message_ids.contains(id))
                });
            }
            rows
        });
        if session.harness != crate::runner::host::ANTIGRAVITY {
            return Ok(rows);
        }
        match rows {
            Some(rows) => self
                .with_step_pictures(session_ref, session, rows)
                .map(Some),
            None => Ok(None),
        }
    }

    /// `rows` with the pictures that readers get on them ([`super::step_pictures`]). A step the
    /// runner hasn't taken in yet has no rows of pictures. The provider would get it changed
    /// later, so the harness's reader says what it will show.
    fn with_step_pictures(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        mut rows: Vec<Row>,
    ) -> Result<Vec<Row>, Refusal> {
        let (reader, new) = self.store.read(session_ref, |tx| {
            let mut new = rows.len();
            for (at, row) in rows.iter().enumerate().rev() {
                let mid = row["id"].as_str().unwrap_or_default();
                if tx.entry_ordinal(&session.lineage, mid)?.is_some() {
                    break;
                }
                new = at;
            }
            tx.show_step_pictures(
                rows[..new]
                    .iter_mut()
                    .filter(|row| row["role"] == "user")
                    .map(std::sync::Arc::make_mut),
            )?;
            Ok((tx.content_reader()?, new))
        })?;
        for row in rows[new..].iter_mut().filter(|row| row["role"] == "user") {
            if let Some(pictures) = reader.step_pictures(row).map_err(unavailable)? {
                pictures.show(std::sync::Arc::make_mut(row));
            }
        }
        Ok(rows)
    }

    /// `rows` as numbered entries. Read as `window` says: the window's entries continue
    /// its cut's ordinals and numbers; the whole transcript is numbered from the first
    /// entry, above the import floor if it has one. The first entry is message 1, or the
    /// one after the session's border: the host holds nothing from before it.
    pub async fn map_rows(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        rows: &[Row],
        window: Option<&WindowBase>,
    ) -> Result<Vec<Entry>, Refusal> {
        let known = {
            let _span = span("known");
            self.compaction_known(session_ref, session, rows).await?
        };
        let views = self
            .compaction()
            .filter(|_| window.is_none())
            .map(|compaction| compaction.sessions.views(session_ref))
            .transpose()
            .map_err(unavailable)?;
        let floor = views
            .as_ref()
            .and_then(|views| views.import_tag_floor)
            .unwrap_or(0);
        let first = match window {
            Some(base) => base.ordinal + 1,
            None => views.as_ref().map_or(1, |views| views.first_ordinal()),
        };
        let checkpoint = window.map_or(floor, |base| base.checkpoint);
        let (mut entries, _) = map_numbered_rows(&session.harness, rows, &known, first, checkpoint)
            .map_err(|error| match error {
                MapError::Unreadable(error) => transcript_unreadable(error),
                MapError::Harness => unavailable(format!(
                    "no compaction entry mapping for harness {}",
                    session.harness
                )),
            })?;
        if let Some(views) = views {
            crate::neutral::number_after_move(&mut entries, views.moved.as_ref());
        }
        self.seed_moved_tail_numbers(session_ref, session, &mut entries, window)?;
        Ok(entries)
    }

    /// `rows`, the window after `base`'s cut (or from the session's start without a base)
    /// read with view `view` applied, as numbered entries: what [`Self::map_rows`] gives
    /// them as, taking each entry the session's
    /// previous read of its window mapped when nothing it was mapped from changed
    /// ([`crate::neutral::session::mapped`]), so a request maps only the messages new
    /// since the one before. With the entries, the sizes of their parts kept with them;
    /// `None` when nothing is kept.
    async fn map_window(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        rows: &[Row],
        base: Option<&WindowBase>,
        view: Option<cortexkit_role_compaction::view::AppliedView>,
    ) -> Result<(Vec<Entry>, Option<PartSizes>), Refusal> {
        let Some(compaction) = self
            .compaction()
            .filter(|compaction| compaction.sessions.mapped().enabled())
        else {
            let entries = self.map_rows(session_ref, session, rows, base).await?;
            return Ok((entries, None));
        };
        // Antigravity's window is mapped whole at each read until its mapping lists its
        // inputs for the kept-entries cache.
        if session.harness == crate::runner::host::ANTIGRAVITY {
            let entries = self.map_rows(session_ref, session, rows, base).await?;
            return Ok((entries, None));
        }
        let known = {
            let _span = span("known");
            self.compaction_known(session_ref, session, rows).await?
        };
        let _span = span("map");
        let scope = crate::neutral::session::mapped::Scope {
            harness: session.harness.clone(),
            lineage: session.lineage.clone(),
            history_version: session.history_version,
            model: session
                .host_model
                .as_ref()
                .or(session.launch.model.as_ref())
                .map(|model| (model.provider.clone(), model.id.clone())),
            base: base.cloned(),
            view,
        };
        let mapped = compaction.sessions.mapped();
        let (first, checkpoint) = match base {
            Some(base) => (base.ordinal + 1, base.checkpoint),
            None => {
                let views = compaction
                    .sessions
                    .views(session_ref)
                    .map_err(unavailable)?;
                (views.first_ordinal(), views.import_tag_floor.unwrap_or(0))
            }
        };
        let entries = match session.harness.as_str() {
            crate::runner::host::OPENCODE2 => mapped.entries_sized(
                session_ref,
                &scope,
                rows,
                first,
                checkpoint,
                |mid, entry| crate::neutral::opencode2::inputs(mid, entry, &known),
                |index, row, ordinal| crate::neutral::opencode2::entry(index, row, ordinal, &known),
            ),
            "pi" => {
                let results = crate::neutral::pi::results(rows);
                mapped.entries_sized(
                    session_ref,
                    &scope,
                    rows,
                    first,
                    checkpoint,
                    |mid, entry| crate::neutral::pi::inputs(mid, entry, &known, &results),
                    |index, row, ordinal| {
                        crate::neutral::pi::entry(index, row, ordinal, &known, &results)
                    },
                )
            }
            crate::runner::host::CLAUDE_CODE => {
                let results = crate::neutral::claude_code::results(rows);
                mapped.entries_sized(
                    session_ref,
                    &scope,
                    rows,
                    first,
                    checkpoint,
                    |mid, entry| crate::neutral::claude_code::inputs(mid, entry, &known, &results),
                    |index, row, ordinal| {
                        crate::neutral::claude_code::entry(index, row, ordinal, &known, &results)
                    },
                )
            }
            other => {
                return Err(unavailable(format!(
                    "no compaction entry mapping for harness {other}"
                )))
            }
        };
        let (mut entries, sizes) = entries.map_err(transcript_unreadable)?;
        self.seed_moved_tail_numbers(session_ref, session, &mut entries, base)?;
        Ok((entries, Some(sizes)))
    }

    /// What the runner knows of the session's messages beyond the host's rows: which
    /// user messages a module's send delivered (a notice: a sender other than the
    /// session's owner, or a template send), whose words each one carries when its send
    /// said so (`speaks_for`), and which view each reply was produced under. The owner's
    /// own prompts are the session's turns, not notices.
    pub async fn compaction_known<R: std::borrow::Borrow<Value>>(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        rows: &[R],
    ) -> Result<crate::neutral::Known, Refusal> {
        self.compaction_known_for(session_ref, session, rows, true)
            .await
    }

    pub(super) async fn compaction_known_for<R: std::borrow::Borrow<Value>>(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        rows: &[R],
        attribute_replies: bool,
    ) -> Result<crate::neutral::Known, Refusal> {
        let rows: Vec<&Value> = rows.iter().map(std::borrow::Borrow::borrow).collect();
        let row_facts = RowFacts(&rows);
        let owner = match &session.owner.principal {
            Principal::Reserved { module_id } => Some(module_id.as_str()),
            _ => None,
        };
        // Only the messages being mapped can be notices here.
        let mids: Vec<&str> = row_facts.mids().collect();
        let mut known = row_facts.known(
            &session.harness,
            &mids,
            |mids| {
                self.store
                    .read(session_ref, |tx| tx.media_sized_messages(mids))
            },
            |encrypted| {
                self.store
                    .read(session_ref, |tx| tx.pi_api_sealed_messages(encrypted))
            },
        )?;
        known.signs_after = session.signs_after;
        let codec = super::store::entry_codec::for_session(session)
            .map_err(|_| unavailable("the entry codec is unreadable"))?;
        let mut journal_mids = Vec::new();
        let mut candidates = Vec::new();
        let mut frames = Vec::new();
        let list = self.serve_host_frame_lists();
        for row in &rows {
            let Some(mid) = row["id"].as_str() else {
                continue;
            };
            match codec.host_parts(row) {
                None => journal_mids.push(mid),
                Some(parts) if !parts.is_empty() => candidates.push(mid),
                Some(_)
                    if session.harness == super::host::OPENCODE2
                        && super::store::entry_codec::opencode2::is_resume_prompt(row) =>
                {
                    candidates.push(mid);
                }
                Some(_) => {}
            }
            let found = codec.steer_frames(&row["message"], list);
            if !found.is_empty() {
                frames.push((mid, found));
            }
        }
        if !frames.is_empty() {
            known.host_frames = self.store.read(session_ref, |tx| {
                let mut recorded = HashMap::new();
                for (mid, candidates) in frames {
                    if let Some(steer) =
                        super::steer_rows::SteerRow::recorded(tx, mid, candidates, list)?
                    {
                        recorded.insert(mid.to_owned(), steer.frames);
                    }
                }
                Ok(recorded)
            })?;
        }
        if !journal_mids.is_empty() {
            let reader = self.store.read(session_ref, |tx| tx.content_reader())?;
            known.host_parts = reader.host_parts(&journal_mids).map_err(unavailable)?;
            // The retry note is a reader fact only. Keep it out of the mapper's
            // inputs as well, so discovering it does not invalidate a kept entry.
            known.host_parts.retain(|_, parts| {
                parts.retain(|part| {
                    part.host_code.as_deref()
                        != Some(cortexkit_role_llm_runner::display::host_codes::SAFETY_STOP_NOTE)
                });
                !parts.is_empty()
            });
        }
        known.sent = self.store.read(session_ref, |tx| {
            candidates
                .iter()
                .filter_map(|mid| match tx.message_send_facts(mid) {
                    Ok(facts) if facts.wrote_message => Some(Ok((*mid).to_owned())),
                    Ok(_) => None,
                    Err(error) => Some(Err(error)),
                })
                .collect::<rusqlite::Result<_>>()
        })?;
        let delivered = self
            .store
            .read(session_ref, |tx| tx.delivered_messages(&mids))
            .map_err(|error| unavailable(format!("the runner store is unreadable: {error}")))?;
        known.written_at = self
            .store
            .read(session_ref, |tx| tx.moved_times(&mids))
            .map_err(|error| unavailable(format!("the runner store is unreadable: {error}")))?;
        // Every stored mark counts, a send's from before entries carried it included: the
        // mark is in no checksum, so serving it moves no digest, history version or view.
        // A message that holds several sends has the mark of the one handed over first, or none
        // when that one has none, as `session.read` serves it (llm-runner `joined_sends`).
        let (delivered, speakers): (Vec<_>, Vec<_>) = delivered.into_iter().unzip();
        let mut told = HashSet::new();
        known.speaks_for = delivered
            .iter()
            .zip(speakers)
            .filter(|(message, _)| told.insert(message.mid.as_str()))
            .filter_map(|(message, speaks_for)| Some((message.mid.clone(), speaks_for?)))
            .collect();
        known.notices = notice_origins(owner, delivered);
        if self.mode == RunnerMode::Personal {
            let candidates: Vec<_> = rows
                .iter()
                .filter_map(|row| {
                    let mid = row["id"].as_str()?;
                    let notice = match session.harness.as_str() {
                        "opencode2" if row["type"] == "synthetic" => mid,
                        "pi" if row["type"] == "custom_message"
                            && row["customType"] == "cortexkit-notice" =>
                        {
                            row["details"]["cortexkit"]["id"].as_str()?
                        }
                        _ => return None,
                    };
                    Some((mid, notice))
                })
                .collect();
            if !candidates.is_empty() {
                let origins = self.store.read(session_ref, |tx| {
                    use rusqlite::OptionalExtension;
                    // The app may have written the message before replying. Its row and
                    // our handover record together establish the origin even then.
                    let mut query = tx.tx.prepare_cached("SELECT source FROM personal_notice
                        WHERE message_id=?1 AND chat=?2 AND (state='delivered' OR handing_to IS NOT NULL)")?;
                    let mut origins = HashMap::new();
                    for (mid, notice) in candidates {
                        if let Some(source) = query.query_row(rusqlite::params![notice, session.session], |row| row.get::<_, String>(0)).optional()? {
                            origins.insert(mid.to_owned(), cortexkit_role_compaction::read::NoticeOrigin::new(source));
                        }
                    }
                    Ok(origins)
                })?;
                known.notices.extend(origins);
            }
        }
        // Sends delivered with a tool result (llm-runner's `tool_result` delivery): the
        // carrying tool part lists them in its `delivered` list, in delivery order, as
        // the compaction contract requires, so the provider sees what the model saw. A
        // request's plan takes its rides from these lists too, so the model sees them
        // only as the view library renders them.
        // Only the tool parts of the messages being mapped need theirs.
        let sends: Vec<SendRecord> = self
            .store
            .read(session_ref, |tx| tx.tool_result_sends_on(&mids))
            .map_err(|error| unavailable(format!("the runner store is unreadable: {error}")))?;
        for (send, landing) in super::tool_result::landings(&sends, &session.lineage) {
            let Some(item) = super::tool_result::delivered_item(send, landing) else {
                continue;
            };
            known
                .delivered
                .entry(landing.call_key.clone())
                .or_default()
                .push(item);
        }
        if let Some(compaction) = self.compaction() {
            if attribute_replies {
                known.generated_under = compaction
                    .sessions
                    .generated_under(session_ref, &row_facts.replies(&session.harness))
                    .await
                    .map_err(unavailable)?;
            }
            if marks_omitted_parts(&session.harness) {
                // Any row can hold omitted parts: a message a restart left behind may be
                // the module's own resume marker, a user row.
                known.omitted = compaction
                    .sessions
                    .recorded_omissions(session_ref, &mids)
                    .map_err(unavailable)?;
            }
        }
        Ok(known)
    }

    /// The session's route to its compaction provider, bound to it under its scope.
    pub fn compaction_route(
        &self,
        session: &SessionRecord,
        facts: &Facts,
    ) -> Result<Box<dyn crate::neutral::provider::Route>, Refusal> {
        let compaction = self
            .compaction()
            .ok_or_else(|| unavailable("this module holds no compaction state"))?;
        let scope = session
            .launch
            .scope
            .clone()
            .ok_or_else(|| unavailable("the session has no scope to bind its route under"))?;
        Ok(compaction
            .routes
            .compaction(&facts.provider, &session.harness, &session.session, scope))
    }

    /// The session's transcript changed durably: tell its provider (the notice, W5.2).
    /// Runs in the background, since a notice waits for the provider, which reads the
    /// session while answering.
    ///
    /// A notice that fails before it reaches the provider (the host's transcript or the
    /// store unreadable for a moment) is tried again after a wait that doubles from
    /// [`NOTICE_RETRY_FIRST`] up to [`NOTICE_RETRY_MAX`], until it goes: an idle session
    /// writes nothing more that would start another. The notice owed is stored before
    /// any of that can fail ([`Self::compaction_notify`]), so a restart meanwhile doesn't
    /// lose it either. A provider that doesn't answer isn't called again this way: what
    /// it missed goes with the session's next notice.
    pub fn compaction_wrote(self: &Arc<Self>, session_ref: &str) {
        // A moved head's provider hears nothing while its first history intake runs: a
        // provider told of part of it would read the session back, and Magic Context gives
        // each read 30 s, which a read behind a minutes-long intake outlasts. The notice
        // stays owed, and the intake's end sends one covering all of it.
        // A notice tells the provider the session's state anyway: a read of it waiting to
        // be tried again needn't be.
        self.read_retries.forget(session_ref);
        if self.hold_notice_for_intake(session_ref) {
            return;
        }
        let Some(compaction) = self.compaction() else {
            return;
        };
        {
            let mut runs = compaction
                .notices
                .0
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            if let Some(again) = runs.get_mut(session_ref) {
                *again = true;
                return;
            }
            runs.insert(session_ref.to_owned(), false);
        }
        let runner = Arc::downgrade(self);
        let session_ref = session_ref.to_owned();
        drop(compaction);
        tokio::spawn(async move {
            let mut wait = NOTICE_RETRY_FIRST;
            loop {
                // A runner that ended isn't kept by its waiting notices, nor is its store. The
                // next one sends what is owed.
                let Some(runner) = runner.upgrade() else {
                    return;
                };
                let Some(compaction) = runner.compaction() else {
                    return;
                };
                let failed = match runner.compaction_notify(&session_ref).await {
                    Ok(()) => false,
                    // The chat went on in another session, which tells the provider itself.
                    Err(_) if runner.has_left(&session_ref) => false,
                    Err(refusal) => {
                        tracing::warn!(target: "runner", session = %session_ref, code = %refusal.code,
                            refusal_message = %refusal.message, retry_in_ms = wait.as_millis() as u64,
                            "compaction notice not sent; trying again");
                        true
                    }
                };
                {
                    let mut runs = compaction
                        .notices
                        .0
                        .lock()
                        .unwrap_or_else(|p| p.into_inner());
                    match runs.get_mut(&session_ref) {
                        // The next pass reads the transcript again, so it covers the
                        // writes that came during this one.
                        Some(again) if failed || *again => *again = false,
                        _ => {
                            runs.remove(&session_ref);
                            compaction.notices.1.notify_waiters();
                            return;
                        }
                    }
                }
                if failed {
                    drop((compaction, runner));
                    tokio::time::sleep(wait).await;
                    wait = (wait * 2).min(NOTICE_RETRY_MAX);
                } else {
                    wait = NOTICE_RETRY_FIRST;
                }
            }
        });
    }

    /// Whether a notice of the session is being sent, or waits to be tried again.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn notice_waits(&self, session_ref: &str) -> bool {
        self.compaction().is_some_and(|compaction| {
            let runs = compaction.notices.0.lock();
            runs.unwrap_or_else(|p| p.into_inner())
                .contains_key(session_ref)
        })
    }

    /// Join the per-session worker rather than starting a competing notice. A dirty
    /// outbox without a worker can be left by a failed call; try it once at the next
    /// ride. The ride's timer bounds the wait, not the worker's life.
    async fn notices_before_ride(self: &Arc<Self>, session_ref: &str) -> bool {
        let Some(compaction) = self.compaction() else {
            return true;
        };
        let mut tried = false;
        loop {
            let finished = compaction.notices.1.notified();
            let running = compaction
                .notices
                .0
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .contains_key(session_ref);
            if running {
                tried = true;
                finished.await;
            } else {
                match compaction.sessions.has_owed_notice(session_ref) {
                    Ok(false) => return true,
                    Ok(true) if !tried => {
                        tried = true;
                        self.compaction_wrote(session_ref);
                    }
                    _ => return false,
                }
            }
        }
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub async fn drain_compaction_notices(self: &Arc<Self>, session_ref: &str) {
        assert!(tokio::time::timeout(
            std::time::Duration::from_secs(5),
            self.notices_before_ride(session_ref)
        )
        .await
        .expect("compaction notices did not settle"));
    }

    /// Send the session's compaction provider the notice it is owed, asking the host
    /// for a marker when one is due: what a stored batch of entries starts.
    pub async fn compaction_notify(&self, session_ref: &str) -> Result<(), Refusal> {
        use crate::neutral::notices::After;

        let mut set_up = false;
        let mut setup_next = false;
        loop {
            match self.compaction_notice_pass(session_ref, setup_next).await? {
                After::Idle => return Ok(()),
                After::SendNext => setup_next = false,
                // A provider that still doesn't know the session after the pass's one
                // Setup is left for the next step, rather than called in a loop.
                After::Setup if set_up => return Ok(()),
                After::Setup => {
                    set_up = true;
                    setup_next = true;
                }
            }
        }
    }

    pub(super) async fn compaction_notice_pass(
        &self,
        session_ref: &str,
        setup: bool,
    ) -> Result<crate::neutral::notices::After, Refusal> {
        use crate::neutral::notices::After;

        let Some(session) = self.session(session_ref)? else {
            return Ok(After::Idle);
        };
        if (session.awaiting_adopt && self.store.has_import(session_ref))
            || !self.implements_compaction_for(&session.harness)
            || session.compaction.is_none()
        {
            return Ok(After::Idle);
        }
        // The notice owed is stored first, before anything here that can fail reads the
        // host or the transcript, so such a failure delays the notice but never loses it.
        // No notice goes to a provider that doesn't manage the session yet, so its
        // transcript isn't read for one: Setup, at the session's next step, names the
        // newest entry, and the next write after it sends the notice. A write that comes
        // while that Setup is answered is past what Setup named; the step sends its
        // notice once Setup is answered ([`Self::compaction_step`]).
        if !setup
            && !self
                .compaction()
                .expect("checked by implements_compaction_for")
                .sessions
                .owe_notice(session_ref)
                .await
                .map_err(unavailable)?
        {
            return Ok(After::Idle);
        }
        // A session whose host isn't running has no transcript to read: its notice
        // waits, stored, for the session's next write.
        let Some(handle) = &session.host else {
            return Ok(After::Idle);
        };
        if self.host_for(&session)?.waits_for_a_person(&handle.id) {
            return Ok(After::Idle);
        }
        let Some(mut facts) = self.compaction_facts(&session).await? else {
            return Ok(After::Idle);
        };
        // A chat that moved here can switch again before its first step. Setup names the view
        // that applies, and without one the provider would take its first view for lost.
        if setup {
            self.install_moved_view(session_ref, &session, &facts)
                .await?;
        }
        let route = self.compaction_route(&session, &facts)?;
        let compaction = self
            .compaction()
            .expect("checked by implements_compaction_for");
        let _omission_setup = if setup && marks_omitted_parts(&session.harness) {
            compaction
                .sessions
                .stage_omitted_setup(session_ref, route.as_ref(), self.now(), true)
                .await
                .map_err(unavailable)?
        } else {
            None
        };
        let (rows, entries, window) = self.compaction_transcript(session_ref, &session).await?;
        facts.fills = self.step_fills(session_ref, &session.harness, &rows);
        // The notice reports what the session's newest request was handed besides its
        // messages.
        facts.surface = self.compaction().and_then(|compaction| {
            compaction
                .last_requests
                .0
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .get(session_ref)
                .and_then(|requests| requests.last.as_ref())
                .and_then(|last| last.counts)
        });
        let plan = compaction
            .sessions
            .next_plan(session_ref, &facts, &entries, window.as_ref())
            .await
            .map_err(unavailable)?;
        let preview = self.peek_plan_note_preview(session_ref);
        let notes = notes::Notes::read(
            self,
            session_ref,
            &session,
            &entries,
            preview.as_ref(),
            &facts.model.model,
            false,
        )?;
        facts.notes_tokens = self
            .plan_note_count_known(session_ref, &session.change, preview.as_ref())
            .then(|| {
                u64::try_from(notes.size(&entries, &plan).persistent_bytes / 4).unwrap_or(u64::MAX)
            });
        // The host's own compaction marker for the applied view's cut: recorded once it's
        // in the transcript and finished, so this notice reports it, and asked for when
        // due. A host that writes no markers is never asked.
        let host = self.host_for(&session)?;
        let markers = host.written_markers(&rows);
        let mut failed = host.failed_markers(&rows);
        // At most two asks: the second only after the host refused the first under an id it
        // already holds as a failed marker, which the rows read here can miss when that
        // marker failed long before (an interrupted compaction kept across restarts).
        for first in [true, false] {
            if !host.writes_markers() {
                break;
            }
            let due = compaction
                .sessions
                .marker_due(
                    session_ref,
                    &markers,
                    &failed,
                    &entries,
                    window.as_ref(),
                    self.now(),
                    || host.marker_id(),
                    |through, checkpoint| host.standing_marker(&rows, through, checkpoint),
                )
                .await
                .map_err(unavailable)?;
            let (Some(marker), Some(handle)) = (due, session.host.as_ref()) else {
                break;
            };
            match host
                .place_marker(&session.key, &handle.id, &marker.id)
                .await
            {
                Ok(()) => {
                    tracing::info!(target: "runner", session = %session_ref,
                        marker = %marker.id, version = marker.version, "asked the host for a compaction marker");
                    break;
                }
                Err(_)
                    if first
                        && host
                            .marker_failed(&session.key, &handle.id, &marker.id)
                            .await =>
                {
                    tracing::info!(target: "runner", session = %session_ref, marker = %marker.id,
                        "the host holds this compaction marker as failed; asking again under a new id");
                    failed.push(marker.id);
                }
                Err(error) => {
                    tracing::warn!(target: "runner", session = %session_ref,
                        %error, "the host didn't take a compaction marker; asked again later");
                    break;
                }
            }
        }
        if setup {
            let outcome = compaction
                .sessions
                .setup(session_ref, &facts, route.as_ref(), &entries, self.now())
                .await
                .map_err(unavailable)?;
            return Ok(
                if outcome == crate::neutral::provider::SetupOutcome::Ready {
                    After::SendNext
                } else {
                    After::Idle
                },
            );
        }
        compaction
            .sessions
            .send_notice(session_ref, &facts, route.as_ref(), &entries)
            .await
            .map_err(unavailable)
    }

    /// The text and checkpoint of the compaction marker the session's host is writing:
    /// the one the runner asked for, while the applied view still cuts where it stands.
    /// `None` when it asked for none, so the host writes no compaction of its own, and
    /// when the view that marker was asked for was dropped or replaced by one cutting
    /// elsewhere since then: a marker there would number the session from a cut no view
    /// keeps. That marker is forgotten, and the notice sent at once asks for one at the
    /// cut applied now, if any.
    pub fn compaction_marker(&self, session_ref: &str) -> Result<Option<Value>, Refusal> {
        let Some(session) = self.session(session_ref)? else {
            return Ok(None);
        };
        let Some(compaction) = self.compaction() else {
            return Ok(None);
        };
        let marker = match compaction
            .sessions
            .marker_to_write(session_ref)
            .map_err(unavailable)?
        {
            MarkerWrite::None => return Ok(None),
            MarkerWrite::Write(marker) => marker,
            MarkerWrite::Stale(marker) => {
                tracing::warn!(target: "runner", session = %session_ref, marker = %marker.id,
                    version = marker.version, through = %marker.through,
                    "refused the host's compaction: the view its marker was asked for no longer cuts there");
                if let Some(runner) = self.self_ref.upgrade() {
                    let session_ref = session_ref.to_owned();
                    tokio::spawn(async move {
                        if let Some(compaction) = runner.compaction() {
                            if let Err(error) = compaction
                                .sessions
                                .forget_marker(&session_ref, &marker.id)
                                .await
                            {
                                tracing::warn!(target: "runner", session = %session_ref, %error,
                                    "a refused compaction marker was not forgotten; asked again later");
                            }
                        }
                        runner.compaction_wrote(&session_ref);
                    });
                }
                return Ok(None);
            }
        };
        Ok(Some(json!({
            "id": marker.id,
            "summary": MARKER_TEXT,
            "checkpoint": {
                "checkpoint": marker.checkpoint,
                "through": marker.through,
                "session": session.session,
            },
        })))
    }

    /// The id of the last message the session's applied view cuts, `None` when it has no
    /// view applied or its view cuts nothing: where the messages a host's compaction
    /// marker cut off start being kept again. See [`Self::is_border`]
    /// for a cut that the host holds no message up to.
    pub fn compaction_cut(&self, session_ref: &str) -> Result<Option<String>, Refusal> {
        let compaction = self
            .compaction()
            .ok_or_else(|| unavailable("this module holds no compaction state"))?;
        compaction
            .sessions
            .applied_cut(session_ref)
            .map_err(unavailable)
    }

    /// Candidate rows for a continuation of an already checked marker read. Only
    /// the ordinary window starting at the applied cut has a direct host range.
    /// The caller must match every shared row against the first page's window;
    /// otherwise it must run the full read, including numbering and view checks.
    pub async fn continued_marker_rows(&self, session_ref: &str, marker: &str) -> Option<Vec<Row>> {
        let session = self.session(session_ref).ok()??;
        let views = self.compaction()?.sessions.views(session_ref).ok()?;
        let cut = views
            .applied
            .as_ref()
            .and_then(crate::neutral::views::cut_through)?;
        if views.pending.is_some()
            || &views.base.as_ref()?.through != cut
            || views.window_at_border(cut).is_some()
        {
            return None;
        }
        let mut rows = self
            .host_rows(session_ref, &session, Some(cut))
            .await
            .ok()??;
        let end = rows.iter().position(|row| row["id"] == marker)?;
        rows.truncate(end);
        Some(rows)
    }

    /// Personal OpenCode can seek its copied rows directly by id. It does not need to
    /// hydrate and map the runner's whole numbered window to find the start of this range.
    pub fn personal_kept_view(
        &self,
        session_ref: &str,
    ) -> Result<(Option<String>, String), Refusal> {
        let session = self
            .session(session_ref)?
            .ok_or_else(|| Refusal::invalid("session_id"))?;
        let views = self
            .compaction()
            .ok_or_else(|| unavailable("this module holds no compaction state"))?
            .sessions
            .views(session_ref)
            .map_err(unavailable)?;
        let cut = views
            .applied
            .as_ref()
            .and_then(crate::neutral::views::cut_through)
            .or_else(|| views.base.as_ref().map(|base| &base.through))
            .or(views.anchor.as_ref())
            .or_else(|| views.moved.as_ref().map(|moved| &moved.through));
        let stamp = json!([
            session.incarnation,
            views.applied_name(),
            cut,
            views.marker,
            views.fallback()
        ]);
        Ok((cut.cloned(), stamp.to_string()))
    }

    /// The host's stored messages below compaction marker `marker` that the applied
    /// view keeps: after its cut (all of them when it has none), oldest first. The host
    /// builds a request only from its newest marker on, so its plugin rebuilds these.
    pub async fn compaction_rows_below(
        &self,
        session_ref: &str,
        marker: &str,
    ) -> Result<Vec<Row>, Refusal> {
        let session = self
            .session(session_ref)?
            .ok_or_else(|| Refusal::invalid("session_id"))?;
        let compaction = self
            .compaction()
            .ok_or_else(|| unavailable("this module holds no compaction state"))?;
        let cut = compaction
            .sessions
            .applied_cut(session_ref)
            .map_err(unavailable)?;
        // The window starts after the applied view's cut, so the rows below the marker it
        // keeps start at the window's start, or after a newer cut inside it.
        let (mut rows, _, base) = self.compaction_transcript(session_ref, &session).await?;
        let mut position = rows.iter().position(|row| row["id"] == marker);
        if position.is_none() {
            // A marker older than the window, such as one a moved-in session brought with
            // it from before its first view's cut: every row the window holds comes after
            // it, so none below it needs restoring.
            if let Some(base) = &base {
                if self.older_than(&session, marker, &base.through).await? {
                    return Ok(Vec::new());
                }
            }
            // The host may keep a copy of the window that missed this marker: one written
            // while no driver followed the host's events, as during a module start. The
            // plugin names a marker only when the host's history holds it, so read the
            // window from the host once more before refusing.
            if let (Some(host), Some(handle)) = (self.host_for(&session).ok(), &session.host) {
                host.drop_held_window(&session.key, &handle.id).await;
                (rows, _, _) = self.compaction_transcript(session_ref, &session).await?;
                position = rows.iter().position(|row| row["id"] == marker);
            }
        }
        let Some(end) = position else {
            return Err(unavailable("the marker isn't in the session's transcript"));
        };
        let start = match cut {
            Some(through) => rows[..end]
                .iter()
                .position(|row| row["id"] == through.as_str())
                .map_or(0, |at| at + 1),
            None => 0,
        };
        rows.truncate(end);
        rows.drain(..start);
        Ok(rows)
    }

    /// Whether host message `marker` was written no later than message `through`, by the
    /// creation times the host recorded for both. False when either can't be read.
    async fn older_than(
        &self,
        session: &SessionRecord,
        marker: &str,
        through: &str,
    ) -> Result<bool, Refusal> {
        let Some(handle) = &session.host else {
            return Ok(false);
        };
        let host = self.host_for(session).map_err(Refusal::from)?;
        let created = |raw: Option<Box<serde_json::value::RawValue>>| {
            raw.and_then(|raw| serde_json::from_str::<Value>(raw.get()).ok())
                .and_then(|row| row["time"]["created"].as_u64())
        };
        let marker = created(
            host.message(&session.key, &handle.id, marker)
                .await
                .ok()
                .flatten(),
        );
        let through = created(
            host.message(&session.key, &handle.id, through)
                .await
                .ok()
                .flatten(),
        );
        Ok(matches!((marker, through), (Some(marker), Some(through)) if marker <= through))
    }

    /// The part numbers the session's next model request shows, for a send's `part_tag`
    /// template slots; `None` for a session whose plan names no compaction provider,
    /// whose requests show no numbers.
    pub(super) async fn next_shown_numbers(
        &self,
        session_ref: &str,
    ) -> Result<Option<Arc<dyn super::delivery::PartNumbers>>, Refusal> {
        let Some(session) = self.session(session_ref)? else {
            return Ok(None);
        };
        let Some(facts) = self.compaction_facts(&session).await? else {
            return Ok(None);
        };
        let Some(compaction) = self.compaction() else {
            return Ok(None);
        };
        let (entries, window) = self.compaction_entries(session_ref, &session).await?;
        let shown = compaction
            .sessions
            .next_shown(session_ref, &facts, &entries, window.as_ref())
            .await
            .map_err(unavailable)?;
        Ok(Some(Arc::new(ShownParts(shown))))
    }

    /// What the session's next model request renders, unless a ride before it answers a new
    /// view: for a host that settles a run's surface before its first request is planned
    /// (Pi, Antigravity), which so compares the request it will send with the one it sent
    /// last ([`super::plan_notes::First`]). `None` for a session whose plan names no
    /// compaction provider.
    pub(super) async fn next_render(
        &self,
        session_ref: &str,
    ) -> Result<Option<crate::neutral::session::NextRender>, Refusal> {
        let Some(session) = self.session(session_ref)? else {
            return Ok(None);
        };
        let Some(facts) = self.compaction_facts(&session).await? else {
            return Ok(None);
        };
        let Some(compaction) = self.compaction() else {
            return Ok(None);
        };
        let (entries, window) = self.compaction_entries(session_ref, &session).await?;
        compaction
            .sessions
            .next_render(session_ref, &facts, &entries, window.as_ref())
            .await
            .map(Some)
            .map_err(unavailable)
    }

    /// The plan the session's last model request was rendered from, with its view's
    /// version and render epoch: the applied view over the session's entries, read as a
    /// step reads them, leaving out the signed reasoning at or before the session's signed
    /// floor as a step does ([`crate::runner::signed_floor`]). `None` for a session
    /// whose plan names no compaction provider.
    ///
    /// Unlike [`Self::compaction_step`] this sends the provider nothing (no Setup, no
    /// ride), applies no waiting view and records no request: a fork of the session is
    /// based on it (`runner::fork`), and a fork leaves its head as it found it.
    pub(super) async fn plan_in_force(
        &self,
        session_ref: &str,
    ) -> Result<Option<(crate::neutral::plan::HostPlan, Option<u64>, u32)>, Refusal> {
        let Some(session) = self.session(session_ref)? else {
            return Ok(None);
        };
        let Some(mut facts) = self.compaction_facts(&session).await? else {
            return Ok(None);
        };
        let Some(compaction) = self.compaction() else {
            return Ok(None);
        };
        facts.signed_floor = self.render_floor(session_ref, &session, None)?;
        facts.reported_floor =
            self.reported_floor(session_ref, &session, facts.signed_floor.clone())?;
        let (entries, window) = self.compaction_entries(session_ref, &session).await?;
        compaction
            .sessions
            .applied_plan(session_ref, &facts, &entries, window.as_ref())
            .await
            .map(Some)
            .map_err(unavailable)
    }

    /// [`Self::plan_in_force`] for a fork of `session`. The first view of a chat that has just
    /// changed its harness waits for the chat's next model step, but a fork can be asked before
    /// that. Without the view its request would hold only the newest messages, with no summary
    /// of what came before.
    pub(super) async fn plan_for_fork(
        &self,
        session_ref: &str,
        session: &SessionRecord,
    ) -> Result<Option<(crate::neutral::plan::HostPlan, Option<u64>, u32)>, Refusal> {
        if let (Some(_), Some(facts)) = (self.compaction(), self.compaction_facts(session).await?) {
            self.install_moved_view(session_ref, session, &facts)
                .await?;
        }
        self.plan_in_force(session_ref).await
    }

    /// The version of the view that a fork of the session would be rendered from.
    #[cfg(any(test, feature = "test-seams"))]
    pub async fn fork_view_version_for_test(&self, session_ref: &str) -> Option<u64> {
        let session = self.session(session_ref).unwrap().unwrap();
        let plan = self.plan_for_fork(session_ref, &session).await.unwrap();
        plan.and_then(|(_, version, _)| version)
    }

    /// A host couldn't render the session's applied compaction view `view_version` where
    /// `at` says (`/oc2/step/render_failed`, `/pi/step/render_failed`, and the Claude Code
    /// gateway in process): the view's rendering fallback moves one way, from rendering it
    /// whole to skipping every `replace` of the named part, or to rendering no view
    /// (compaction contract W6.6a, [`crate::neutral::views::Views::render_failed`]). Every
    /// later plan of that version renders by it, on every host. Answers whether the
    /// fallback moved, which tells the host to plan and render the step again; `false` when
    /// a newer view is applied, the session has no compaction provider, or the version
    /// already renders no view, and the host refuses the step as before. A skip is checked
    /// against the session's history as a step reads it.
    pub async fn render_failed(
        &self,
        session_ref: &str,
        view_version: u64,
        at: crate::neutral::views::FailedAt,
    ) -> Result<bool, Refusal> {
        let at = at.normalized();
        let session = self
            .session(session_ref)?
            .ok_or_else(|| Refusal::invalid("session_id"))?;
        let Some(mut facts) = self.compaction_facts(&session).await? else {
            return Ok(false);
        };
        let Some(compaction) = self.compaction() else {
            return Ok(false);
        };
        facts.signed_floor = self.render_floor(session_ref, &session, None)?;
        let (entries, window, _, _) = self.compaction_entries_sized(session_ref, &session).await?;
        let moved = compaction
            .sessions
            .render_failed(
                session_ref,
                &facts,
                view_version,
                &at,
                &entries,
                window.as_ref(),
            )
            .await
            .map_err(unavailable)?;
        if moved {
            // The provider's report, owed when it declared it takes one, goes out now.
            if let Some(runner) = self.self_ref.upgrade() {
                runner.compaction_wrote(session_ref);
            }
        }
        Ok(moved)
    }

    /// A host's report on its render-failed route (`/oc2/step/render_failed`,
    /// `/pi/step/render_failed`), whose body [`render_failed_report`] reads: answered
    /// `{accepted: true, retry}`, where `retry` says the view's rendering fallback moved
    /// and the host plans and renders the step again ([`Self::render_failed`]). Answered
    /// at once, never queued: the host waits on it inside the step that failed.
    pub async fn render_failed_answer(
        &self,
        session_ref: &str,
        value: &Value,
    ) -> Result<Value, &'static str> {
        let (version, at) = render_failed_report(value)?;
        let retry = self
            .render_failed(session_ref, version, at)
            .await
            .map_err(|refusal| {
                tracing::warn!(target: "compaction", session = session_ref, version,
                    code = %refusal.code, refusal_message = %refusal.message,
                    "a host's report that it couldn't render a compaction view wasn't applied; the step is refused");
                "shim_unavailable"
            })?;
        Ok(json!({"accepted": true, "retry": retry}))
    }

    /// Before a model request of the session: Setup when its provider doesn't manage
    /// it yet, a ride when the request rewrites the cache anyway or wouldn't fit, then
    /// the plan the request renders. `surface` digests the request's system text and
    /// tools, and `surface_text` holds them (the system text and stored tool records)
    /// so their token counts go on the session's next notice. `None` for a session
    /// whose plan names no compaction provider.
    ///
    /// When the provider manages no view of the session, after a refused or unanswered
    /// Setup with none applied, the step must not reach the model (W1.3a): this records
    /// the refusal against the session's active run, which then ends `error` with
    /// `compaction_unavailable`, and answers it. A step the session's compaction withholds
    /// ends the same way: one with no view applied over history a move or a written marker
    /// already cut, and one still over the model's window after a ride that brought no
    /// view ([`crate::neutral::session::WITHHELD`]).
    ///
    /// `rendered_at_ms` is when the host renders the request, by the host's own clock:
    /// its reply is stamped later, so the reply is attributed to this request's view.
    ///
    /// `offered` names the pending plan change a run's first request is offered for
    /// install, on a host that confirms the install only after it has rendered that
    /// request (OpenCode 2's plugin). The change is in effect for the whole run, so a
    /// compaction item it adds already manages this request, and Setup goes to that
    /// provider now rather than one request into the run. `None` everywhere else.
    pub async fn compaction_step(
        &self,
        session_ref: &str,
        surface: &str,
        surface_text: Option<(&str, &Value)>,
        rendered_at_ms: Option<u64>,
        offered: Option<u64>,
    ) -> Result<Option<StepPlan>, Refusal> {
        self.compaction_step_with_thinking_mode(
            session_ref,
            surface,
            surface_text,
            rendered_at_ms,
            offered,
            RequestFacts::default(),
        )
        .await
    }

    /// Like `compaction_step`, with the thinking mode from a host that can inspect
    /// the actual request rather than infer the mode from its selected effort, and the
    /// account the request goes out on from a host that knows it before the step
    /// ([`super::host::Host::names_request_accounts`]): a step on a different account
    /// than the previous request's rides `account_change`.
    pub async fn compaction_step_with_thinking_mode(
        &self,
        session_ref: &str,
        surface: &str,
        surface_text: Option<(&str, &Value)>,
        rendered_at_ms: Option<u64>,
        offered: Option<u64>,
        request: RequestFacts<'_>,
    ) -> Result<Option<StepPlan>, Refusal> {
        let RequestFacts {
            thinking,
            account,
            own_signs,
        } = request;
        let _move_activity =
            self.move_activity(session_ref, crate::agent_data::freeze::Work::Compaction)?;
        let preview = self.take_plan_note_preview(session_ref);
        // Whatever an earlier step left in the session's slot isn't this step's.
        self.forget_step_waits(session_ref);
        let _total = span("total");
        let loading = span("session");
        let mut session = self
            .session(session_ref)?
            .ok_or_else(|| Refusal::invalid("session_id"))?;
        drop(loading);
        if session.awaiting_adopt && self.store.has_import(session_ref) {
            return Err(super::import::admission::session_moving());
        }
        if session.compaction.is_none() {
            session.compaction = session
                .change
                .pending
                .as_ref()
                .filter(|pending| Some(pending.generation) == offered)
                .and_then(|pending| pending.compaction_added.as_deref().cloned());
        }
        let facts = {
            let _span = span("facts");
            self.compaction_facts_with_effort(&session).await?
        };
        let Some((mut facts, effort_change_cache)) = facts else {
            if session.harness == crate::runner::host::CLAUDE_CODE {
                return Ok(None);
            }
            // No compaction provider means a known zero view, not an unknown view.
            // Only read the existing floor here: telemetry must not add request writes.
            if offered.is_some() {
                self.refresh_session_reasoning(&session).await;
            }
            let bound = self.session_binds_reasoning(&session);
            let catalog_moves_floor = self
                .offered_catalog(session_ref, &session, offered)?
                .is_some_and(|catalog| {
                    super::signed_floor::definitions_move(&session, &catalog.tools, bound)
                });
            if let Ok(floor) = self.store.snapshot(session_ref, |tx| {
                let moves_floor = session.change.pending.as_ref().is_some_and(|pending| {
                    Some(pending.generation) == offered
                        && super::signed_floor::change_moves(&session, pending, bound)
                });
                if moves_floor || catalog_moves_floor {
                    if let Some((mid, _)) = tx.newest_assistant_entry(&session.lineage, None)? {
                        return Ok(Some(mid));
                    }
                }
                Ok(tx.signed_floor()?.map(|floor| floor.through_mid))
            }) {
                self.remember_step_causes(session_ref, &session, surface_text, None, floor);
            } else {
                self.store.step_causes.forget(session_ref);
            }
            return Ok(None);
        };
        // A run's first request offered a change that moves the floor renders under the
        // floor that change records once the host confirms it.
        facts.signed_floor = self.render_floor(session_ref, &session, offered)?;
        facts.reported_floor =
            self.reported_floor(session_ref, &session, facts.signed_floor.clone())?;
        let refuse = |runner: &Runner, refusal: Refusal| {
            runner.refuse_step_because(
                session_ref,
                super::steps::COMPACTION_UNAVAILABLE,
                Some(&refusal.message),
            );
            refusal
        };
        if !self.implements_compaction_for(&session.harness) {
            return Err(refuse(self, unavailable("this host can't render a view")));
        }
        let route = self.ordered_ride_route(
            session_ref,
            self.timed_route(session_ref, self.compaction_route(&session, &facts)?),
        );
        // A session moved here from another host has its provider's first view waiting
        // to be installed before its first step; a step never runs without it.
        let installing = span("moved_view");
        if let Err(refusal) = self.install_moved_view(session_ref, &session, &facts).await {
            return Err(refuse(self, refusal));
        }
        drop(installing);
        let compaction = self
            .compaction()
            .expect("checked by implements_compaction_for");
        // A session a move or a written marker already cut, with no view applied or
        // waiting and a provider that manages it, has no request to send whatever the
        // step would read: the step is withheld before it reads anything. The notice that
        // tells the provider why its view went is sent, as for any withheld step.
        let withheld = compaction
            .sessions
            // A session translated here from another harness (`harness_move`) already has
            // a durable cut. Don't wait for Setup (which would otherwise read a window) to
            // require its initial view.
            .withheld_now(session_ref, !session.lineage.starts_with("lin_move_"))
            .map_err(|error| refuse(self, unavailable(error)))?;
        if let Some(reason) = withheld {
            tracing::warn!(target: "compaction", session = session_ref, reason,
                "refused a step before it read the session; its run ends compaction_unavailable");
            if let Some(runner) = self.self_ref.upgrade() {
                runner.compaction_wrote(session_ref);
            }
            return Err(refuse(
                self,
                unavailable(format!("{}: {reason}", crate::neutral::session::WITHHELD)),
            ));
        }
        // A write from here on is one Setup can't name: the step reads the transcript
        // just after this.
        compaction.sessions.step_begins(session_ref);
        let omission_setup_at = marks_omitted_parts(&session.harness).then(|| self.now());
        let _omission_setup = if let Some(now) = omission_setup_at {
            compaction
                .sessions
                .stage_omitted_setup(session_ref, route.as_ref(), now, false)
                .await
                .map_err(unavailable)?
        } else {
            None
        };
        // The entries' part sizes, kept with them, let the estimate count only the parts of
        // messages mapped since the last request.
        let (mut entries, window, sizes, fills) =
            match self.compaction_entries_sized(session_ref, &session).await {
                Ok(read) => read,
                Err(refusal) => return Err(refuse(self, refusal)),
            };
        facts.fills = fills;
        if own_signs && session.signs_after.is_none() {
            // The stored messages are all that this request carries, and the next reply is still
            // unwritten.
            let newest = self.store.begin_own_signs(session_ref, &session.lineage)?;
            session.signs_after = newest;
            facts.signs_after = newest;
        }
        let notes = notes::Notes::read(
            self,
            session_ref,
            &session,
            &entries,
            preview.as_ref(),
            &facts.model.model,
            offered.is_some(),
        )?;
        let now = omission_setup_at.unwrap_or_else(|| self.now());
        let selection = super::plan_notes::RequestSelection::new(
            &session.harness,
            facts.model.clone(),
            thinking,
        );
        let previous_selection = session
            .change
            .last_request
            .as_ref()
            .and_then(|mark| mark.selection.as_ref());
        let last = compaction
            .last_requests
            .0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session_ref)
            .and_then(|requests| requests.last.clone());
        let counted = surface_text.map(|(system, tools)| surface_checksum(system, tools));
        let counts = match last.as_ref() {
            // The same model handed the same records: even changes to registration
            // metadata invalidate this cache, though only offered definitions count.
            Some(last) if last.model == facts.model && last.counted == counted => last.counts,
            _ => {
                let _span = span("surface_counts");
                surface_text
                    .and_then(|(system, tools)| SurfaceCounts::count(&facts.model, system, tools))
            }
        };
        // `before_step` adds the history the view renders to the counted surface.
        let request_tokens =
            surface_text.map_or(0, |(system, tools)| request_tokens(counts, system, tools));
        let before = crate::neutral::rides::Before {
            now_ms: now,
            // Proven only where Setup lists `cache_expired`.
            cache_expired: facts.detects_cache_expiry && self.cache_expired(session_ref, now),
            model: &facts.model,
            // A refused trial restores the durable selection, but the in-memory
            // request still describes the refused model and priority. After a
            // restart compare only effort and priority on the same model.
            previous_model: previous_selection
                .filter(|previous| {
                    last.is_some()
                        || (previous.model.provider == selection.model.provider
                            && previous.model.model == selection.model.model)
                })
                .map(|previous| &previous.model)
                .or_else(|| last.as_ref().map(|last| &last.model)),
            thinking_modes: previous_selection
                .and_then(|previous| previous.thinking.zip(selection.thinking)),
            effort_change_cache,
            surface,
            previous_surface: last.as_ref().map(|last| last.surface.as_str()),
            // Only a host that named both accounts can show a change: a request after a
            // restart, or one whose account isn't known yet, compares with nothing.
            account_changed: facts.detects_account_change
                && matches!(
                    (last.as_ref().and_then(|last| last.account.as_deref()), account),
                    (Some(previous), Some(now)) if previous != now
                ),
            request_tokens,
            usable_tokens: facts.context_window.saturating_sub(facts.output_reserve),
            // A length refusal kept for the session is read under its lock in
            // `before_step`.
            refused: None,
            replanned: false,
        };
        let mut step = compaction
            .sessions
            .before_step_sized_with_notes(
                session_ref,
                &facts,
                route.as_ref(),
                &before,
                &entries,
                window.as_ref(),
                sizes.as_ref(),
                &|plan| notes.size(&entries, plan),
                matches!(
                    session.harness.as_str(),
                    crate::runner::host::OPENCODE2 | crate::runner::host::PI
                ),
            )
            .await;
        // The window stopped being the session's history (its first view didn't apply, or
        // the applied view stopped fitting): the step is planned again over the window
        // that is true now. That starts at the applied view's cut, read by id, and a view
        // whose cut is gone is dropped as any read drops it ([`gone`]). A session a move
        // or a written marker already cut, left with no view, is withheld without a read;
        // one no cut reached renders its whole history, which its request carries.
        if window.is_some()
            && matches!(&step, Err(error) if error == crate::neutral::session::STALE_WINDOW)
        {
            let withheld_now = || {
                compaction
                    .sessions
                    .withheld_now(session_ref, false)
                    .map_err(|error| refuse(self, unavailable(error)))
            };
            let replan = match withheld_now()? {
                Some(reason) => Err(reason),
                None => match self
                    .compaction_read(session_ref, &session, Read::Render)
                    .await
                {
                    Ok(read) => match withheld_now()? {
                        Some(reason) => Err(reason),
                        None => Ok(read),
                    },
                    Err(refusal) => return Err(refuse(self, refusal)),
                },
            };
            step = match replan {
                Err(reason) => Err(format!("{}: {reason}", crate::neutral::session::WITHHELD)),
                Ok(read) => {
                    entries = read.entries;
                    let notes = notes::Notes::read(
                        self,
                        session_ref,
                        &session,
                        &entries,
                        preview.as_ref(),
                        &facts.model.model,
                        offered.is_some(),
                    )?;
                    let facts = Facts {
                        fills: self.step_fills(session_ref, &session.harness, &read.rows),
                        ..facts.clone()
                    };
                    let before = crate::neutral::rides::Before {
                        replanned: true,
                        ..before.clone()
                    };
                    compaction
                        .sessions
                        .before_step_sized_with_notes(
                            session_ref,
                            &facts,
                            route.as_ref(),
                            &before,
                            &entries,
                            read.window.as_ref(),
                            read.sizes.as_ref(),
                            &|plan| notes.size(&entries, plan),
                            matches!(
                                session.harness.as_str(),
                                crate::runner::host::OPENCODE2 | crate::runner::host::PI
                            ),
                        )
                        .await
                }
            };
        }
        // A write that came while Setup was answered found no Setup answered yet, so its
        // notice went nowhere, and Setup named only the entries this step read before it.
        // Nothing else sends what that write left owed before the session's next write,
        // which may be long in coming when this request fails or waits. The notice reads
        // the transcript afresh, so it carries the write.
        //
        // A step withheld from the model writes nothing either, so nothing else sends the
        // notice that tells the provider a view it handed over was dropped
        // (`view_refused`), and the provider's next view is what lets the session's steps
        // go out again.
        let withheld = matches!(&step, Err(error) if crate::neutral::session::is_withheld(error));
        if compaction.sessions.take_set_up(session_ref) || withheld {
            if let Some(runner) = self.self_ref.upgrade() {
                runner.compaction_wrote(session_ref);
            }
        }
        let step = step.map_err(|error| {
            if error == crate::neutral::session::PROVIDER_AWAY {
                Refusal::new(super::steps::RECOVERING, &error, None)
            } else {
                refuse(self, unavailable(error))
            }
        })?;
        let recording = span("record");
        if let Some(at_ms) = rendered_at_ms.filter(|_| step.managed) {
            // What the model is shown under each number, kept for the output references
            // its reply makes: every newly numbered part, and which numbers this request
            // shows. Stored before the request's answer returns, so before its reply.
            compaction
                .sessions
                .rendered_from(
                    session_ref,
                    at_ms,
                    &entries,
                    step.plan.shown(&entries),
                    step.estimate,
                )
                .await
                .map_err(unavailable)?;
        }
        drop(recording);
        if !step.managed {
            return Err(refuse(
                self,
                unavailable(format!("{} manages no view of the session", facts.provider)),
            ));
        }
        if previous_selection != Some(&selection) {
            self.store.write(session_ref, |tx| {
                if let Some(mut current) = tx
                    .session::<SessionRecord>()?
                    .filter(|current| current.lineage == session.lineage)
                {
                    current
                        .change
                        .last_request
                        .get_or_insert_with(Default::default)
                        .selection = Some(selection);
                    tx.put_session(&current, now)?;
                }
                Ok(())
            })?;
        }
        compaction
            .last_requests
            .0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .entry(session_ref.to_owned())
            .or_default()
            .last = Some(LastRequest {
            model: facts.model.clone(),
            surface: surface.to_owned(),
            counts,
            counted,
            account: account.map(str::to_owned),
        });
        self.remember_step_causes(
            session_ref,
            &session,
            surface_text,
            step.view_version,
            facts
                .signed_floor
                .as_ref()
                .map(|floor| floor.through_mid.clone()),
        );
        // A new view can have moved the cut: what it closed is sealed in the background.
        if step.history.is_some() {
            self.queue_sealing(session_ref, false);
        }
        Ok(Some(step))
    }

    /// Apply the provider's first view and the move's numbering checkpoint before rendering
    /// a moved session. The view waits in the imported state or in the operator's moved-views
    /// folder. A refusal leaves it waiting and stops the step, so the old history never
    /// reaches the model uncompacted.
    async fn install_moved_view(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        facts: &Facts,
    ) -> Result<(), Refusal> {
        // An import's first view landed with its session, not at a model step.
        if self.store.has_import(session_ref) {
            return Ok(());
        }
        let compaction = self
            .compaction()
            .ok_or_else(|| unavailable("this module holds no compaction state"))?;
        let translated_views = session
            .lineage
            .starts_with("lin_move_")
            .then(|| compaction.sessions.views(session_ref).map_err(unavailable))
            .transpose()?;
        let stored_waiting = translated_views
            .as_ref()
            .and_then(|views| views.waiting_moved_view.as_ref());
        let waiting = match (stored_waiting, &compaction.moved_views) {
            (Some(waiting), _) => waiting.clone(),
            (None, Some(dir)) => {
                match crate::moved_view::waiting(dir, &session.session).map_err(unavailable)? {
                    Some(waiting) => waiting,
                    None => return Ok(()),
                }
            }
            (None, None) => return Ok(()),
        };
        let from_store = stored_waiting.is_some();
        let views = match translated_views {
            Some(views) => views,
            None => compaction
                .sessions
                .views(session_ref)
                .map_err(unavailable)?,
        };
        let translated = self.store.read(session_ref, |tx| {
            super::harness_move::seed(tx.tx, session_ref, &session.lineage)
        })?;
        let seeded = translated.is_some() && views.applied.is_none() && views.base.is_none();
        if let (true, Some(seed)) = (views.moved_in_use(), &translated) {
            if views.applied.is_none() && views.base.is_none() {
                let border = views.border.as_ref();
                self.install_view_in_use(session_ref, session, facts, &waiting, border, seed)
                    .await?;
            }
        } else if views.moved.is_none() || seeded {
            // Check the view over the window after its own cut without reading moved
            // history. Refuse it and leave it waiting if its cut is gone or it names
            // a message outside that window.
            let version = waiting.view.version;
            let cut = crate::neutral::views::cut_through(&waiting.view).cloned();
            let mut checkpoint = waiting.tag_checkpoint;
            if let (Some(seed), Some(moved), Some(cut)) = (&translated, &views.moved, &cut) {
                let floor = views.move_in_tag_floor.unwrap_or(moved.checkpoint);
                if waiting.tag_checkpoint < floor {
                    return Err(unavailable(format!(
                        "the moved view's checkpoint {} is below the recorded floor {}",
                        waiting.tag_checkpoint, floor
                    )));
                }
                let ordinal = self
                    .store
                    .read(session_ref, |tx| tx.entry_ordinal(&session.lineage, cut))?;
                match ordinal {
                    Some(ordinal) if ordinal < seed.tail_ordinal - 1 => {
                        let refusal = crate::neutral::views::CUT_BEFORE_MOVE_REFUSAL(moved);
                        return Err(unavailable(format!(
                            "the moved session's first view was refused: {refusal:?}"
                        )));
                    }
                    None if cut != &moved.through => {
                        return Err(unavailable(
                            "the moved view's cut is not in the destination index",
                        ))
                    }
                    _ => (),
                }
                if views.move_in_tag_floor.is_some() {
                    // The reply only acknowledges the source floor. Number the new
                    // window from the local checkpoint through the actual cut.
                    checkpoint = if cut == &moved.through {
                        moved.checkpoint
                    } else if cut == &seed.tail_mid {
                        seed.checkpoint_after_tail()
                    } else {
                        self.store
                            .read(session_ref, |tx| {
                                tx.numbers_through(ordinal.expect("the cut was indexed"), Some(cut))
                            })?
                            .ok_or_else(|| unavailable("the moved view's cut has no numbering"))?
                            .max(moved.checkpoint)
                    };
                }
            }
            let window = match &cut {
                Some(cut) => self
                    .moved_cut_window(session_ref, session, cut, checkpoint)
                    .await?
                    .map(|(_, entries, base)| (entries, base)),
                None => None,
            };
            let mut installed = match (&window, &cut) {
                (Some((entries, base)), _) => {
                    compaction
                        .sessions
                        .install_moved(
                            session_ref,
                            facts,
                            waiting.view.clone(),
                            checkpoint,
                            entries,
                            Some(base),
                        )
                        .await
                }
                (None, Some(cut)) => Err(crate::neutral::views::InstallRefusal::Refused(
                    cortexkit_role_compaction::view::ViewRefusal::UnknownMessage {
                        mid: cut.clone(),
                    },
                )),
                (None, None) => Err(crate::neutral::views::InstallRefusal::NoCut),
            };
            if let (
                Err(crate::neutral::views::InstallRefusal::Outside(mid)),
                Some((entries, base)),
            ) = (&installed, &window)
            {
                let index =
                    crate::neutral::views::first_outside(&waiting.view, entries, Some(base))
                        .map_or(0, |(index, _)| index);
                let refusal = self
                    .outside_refusal(
                        session_ref,
                        session,
                        &waiting.view,
                        index,
                        mid,
                        entries,
                        Some(base),
                    )
                    .await?;
                installed = Err(crate::neutral::views::InstallRefusal::Refused(refusal));
            }
            // The entries after the move's cut, numbered as the installed view numbers them:
            // from above the move's checkpoint.
            let after_cut = window.map(|(entries, _)| entries);
            if let Err(refusal) = installed {
                tracing::warn!(target: "runner", session = %session_ref, version,
                    refusal = ?refusal, "a moved session's first view was refused; its steps are refused until one installs");
                return Err(unavailable(format!(
                    "the moved session's first view was refused: {refusal:?}"
                )));
            }
            // The messages after the move's cut were taken into the index numbered on from
            // the moved history, before the move's checkpoint was known: their rows take
            // the installed numbering, and the messages after them follow it.
            if let (Some(mut entries), Some(cut)) = (after_cut, &cut) {
                if let Some(seed) = &translated {
                    entries.retain(|entry| entry.mid != seed.tail_mid);
                }
                self.number_moved_window(session_ref, session, cut, &entries);
            }
            tracing::info!(target: "runner", session = %session_ref, version,
                checkpoint, "installed a moved session's first view");
        }
        if !from_store {
            if let Some(dir) = &compaction.moved_views {
                if let Err(error) = crate::moved_view::remove(dir, &session.session) {
                    tracing::warn!(target: "runner", session = %session_ref, %error,
                        "an installed moved view's file was not removed; removed at the next step");
                }
            }
        }
        Ok(())
    }

    /// Install the first view of a session whose messages came here in use. Its closed ones, up
    /// to `border`, stayed in sealed files. All of its own are read.
    async fn install_view_in_use(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        facts: &Facts,
        waiting: &crate::moved_view::Waiting,
        border: Option<&thalamus_harness_archive::SealedThrough>,
        seed: &crate::neutral::views::TranslatedSeed,
    ) -> Result<(), Refusal> {
        let version = waiting.view.version;
        // The provider counts on from this number for what the chat says next, so a
        // different one would let its edits name the wrong parts.
        let above = seed.checkpoint_after_tail();
        if waiting.tag_checkpoint != above {
            return Err(unavailable(format!(
                "the moved view's checkpoint {} isn't {above}, the number this session's new parts start above",
                waiting.tag_checkpoint
            )));
        }
        let rows = self
            .host_rows(session_ref, session, None)
            .await?
            .unwrap_or_default();
        let entries = self.map_rows(session_ref, session, &rows, None).await?;
        let compaction = self
            .compaction()
            .ok_or_else(|| unavailable("this module holds no compaction state"))?;
        let behind = match border {
            Some(border) => self
                .cuts_closed_history(session_ref, session, border, &waiting.view)
                .await?
                .then(|| crate::neutral::views::cut_before_border(border)),
            None => None,
        };
        let installed = match behind {
            Some(refusal) => Err(crate::neutral::views::InstallRefusal::Refused(refusal)),
            None => {
                compaction
                    .sessions
                    .install_after_border(session_ref, facts, waiting.view.clone(), &entries)
                    .await
            }
        };
        if let Err(refusal) = installed {
            tracing::warn!(target: "runner", session = %session_ref, version,
                refusal = ?refusal, "a moved session's first view was refused; its steps are refused until one installs");
            return Err(unavailable(format!(
                "the moved session's first view was refused: {refusal:?}"
            )));
        }
        tracing::info!(target: "runner", session = %session_ref, version,
            "installed the first view of a session whose messages came in use");
        Ok(())
    }

    /// Whether `view` cuts at a message before `border`, which this session serves from
    /// sealed files. A cut its own index holds, or at the border, is none; one that neither
    /// holds is left to the check of the view, which refuses it as unknown.
    async fn cuts_closed_history(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        border: &thalamus_harness_archive::SealedThrough,
        view: &cortexkit_role_compaction::view::View,
    ) -> Result<bool, Refusal> {
        let Some(cut) = crate::neutral::views::cut_through(view) else {
            return Ok(true);
        };
        let line = self.whole_line(session_ref, session).await?;
        if self
            .indexed_ordinal(session_ref, session, &line, cut)?
            .is_some()
        {
            return Ok(false);
        }
        self.holds_closed(session_ref, border, cut).await
    }

    /// A model request of the session goes out under plan `generation`: kept, with the
    /// runner's clock now, as the newest request the session's plan view names
    /// (`session.plan_view`'s `newest_step`). Memory only.
    pub fn request_handed(&self, session_ref: &str, generation: u64) {
        let Some(compaction) = self.compaction() else {
            return;
        };
        let at_ms = self.now();
        compaction
            .last_requests
            .0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .entry(session_ref.to_owned())
            .or_default()
            .handed = Some(Handed { generation, at_ms });
    }

    /// A model request of the session went out without asking the module, rendered at
    /// `at_ms` by the host's clock: its host's plugin says so afterwards. Kept in memory
    /// for the session's next size reading.
    pub fn request_unasked(&self, session_ref: &str, at_ms: u64) {
        if let Some(compaction) = self.compaction() {
            compaction.sessions.request_unasked(session_ref, at_ms);
        }
    }

    /// The provider answered the request behind the session's stored reply `mid` and
    /// counted `prompt_tokens` for it, on a host whose rows name no usage. Memory only:
    /// after a module start the session has no reading until its next reply.
    pub fn request_answered(&self, session_ref: &str, mid: &str, prompt_tokens: u64) {
        if let Some(compaction) = self.compaction() {
            compaction
                .last_requests
                .0
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .entry(session_ref.to_owned())
                .or_default()
                .answered = Some((mid.to_owned(), prompt_tokens));
        }
    }

    /// The fill of each step among `rows`, a session's host rows on `harness`, whose usage
    /// isn't how full the window was ([`crate::neutral::session::fill`]): read by that
    /// host's mapping. Pi keeps no step whose usage sums more than one run, so each of its
    /// steps reads its usage. An Antigravity row has no usage, so its newest answered step
    /// is the one with a fill ([`Self::request_answered`]).
    fn step_fills(&self, session_ref: &str, harness: &str, rows: &[Row]) -> StepFills {
        match harness {
            crate::runner::host::OPENCODE2 => crate::neutral::opencode2::fills(rows),
            crate::runner::host::ANTIGRAVITY => {
                let mut fills = StepFills::default();
                let answered = self.compaction().and_then(|compaction| {
                    compaction
                        .last_requests
                        .0
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .get(session_ref)?
                        .answered
                        .clone()
                });
                if let Some((mid, tokens)) = answered {
                    fills.insert(&mid, crate::neutral::session::fill::Fill::Reported(tokens));
                }
                fills
            }
            _ => StepFills::default(),
        }
    }

    /// The newest model request of the session this process handed over
    /// ([`Self::request_handed`]).
    pub(crate) fn handed_request(&self, session_ref: &str) -> Option<Handed> {
        self.compaction()?
            .last_requests
            .0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session_ref)?
            .handed
    }

    /// Forget what this process remembers of the session's model requests, for a session
    /// whose content is erased: a session that comes back under the same id starts over.
    pub(crate) fn forget_requests(&self, session_ref: &str) {
        if let Some(compaction) = self.compaction() {
            compaction
                .last_requests
                .0
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(session_ref);
        }
    }

    /// Record a refused model step against its run. An intake pass can record the reason
    /// directly with [`Self::record_step_refusal`] when it hasn't seen a refused step.
    pub fn refuse_step(&self, session_ref: &str, reason: &str) {
        self.refuse_step_because(session_ref, reason, None);
    }

    /// [`Self::refuse_step`], with `why`: the refusal's own account of what went wrong,
    /// which the run's error carries if the run ends on this refusal. It names no message
    /// text, only what failed (a message's place and hash, say).
    pub fn refuse_step_because(&self, session_ref: &str, reason: &str, why: Option<&str>) {
        match self.record_step_refusal_because(session_ref, reason, why) {
            Ok(true) => {}
            Ok(false) => {
                tracing::warn!(target: "runner", session = session_ref, reason,
                    "a model-step refusal was not recorded: no active or pending run");
            }
            Err(error) => {
                tracing::warn!(target: "runner", session = session_ref, reason, %error,
                    "a model-step refusal could not be recorded");
            }
        }
    }

    /// Give a run a reason to end with if its host stops without an answer. Reports
    /// whether a run was found for the refusal.
    ///
    /// The run is the active one, or else the newest still `pending`: a host can refuse
    /// a step before the runner has seen that run's prompt land (OpenCode 2 starts the
    /// step as soon as it stores the prompt), and the run stays `pending` until then.
    pub fn record_step_refusal(&self, session_ref: &str, reason: &str) -> Result<bool, Error> {
        self.record_step_refusal_because(session_ref, reason, None)
    }

    fn record_step_refusal_because(
        &self,
        session_ref: &str,
        reason: &str,
        why: Option<&str>,
    ) -> Result<bool, Error> {
        let run = self.store.read(session_ref, |tx| {
            let runs = tx.live_runs::<RunRecord>()?;
            let newest = |state: &'static str| {
                runs.iter()
                    .rev()
                    .find(|run| run.state == state)
                    .map(|run| (run.run_id.clone(), state))
            };
            Ok(newest("active").or_else(|| newest("pending")))
        })?;
        let Some((run_id, state)) = run else {
            return Ok(false);
        };
        let refusal = StepRefusal {
            run_id,
            reason: reason.to_owned(),
        };
        self.store.write(session_ref, |tx| {
            tx.set_step_refusal(Some(&refusal), self.now())
        })?;
        // The record replaced any earlier one, so an earlier reason must not outlive it.
        let mut whys = self
            .step_refusal_whys
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        match why.filter(|why| !why.is_empty()) {
            Some(why) => {
                whys.insert(
                    session_ref.to_owned(),
                    RefusalWhy {
                        refusal: refusal.clone(),
                        why: why.to_owned(),
                    },
                );
            }
            None => {
                whys.remove(session_ref);
            }
        }
        drop(whys);
        tracing::info!(target: "runner", session = session_ref, run = %refusal.run_id, state,
            reason, why, "a step refusal is recorded against its run");
        Ok(true)
    }

    /// The reason given for `refusal`, the session's stored step refusal, when this
    /// process recorded it with one ([`Self::refuse_step_because`]).
    pub(crate) fn step_refusal_why(
        &self,
        session_ref: &str,
        refusal: &StepRefusal,
    ) -> Option<String> {
        self.step_refusal_whys
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session_ref)
            .filter(|kept| kept.refusal == *refusal)
            .map(|kept| kept.why.clone())
    }

    /// Forget the reason kept for `refusal` once its record is gone.
    pub(crate) fn forget_step_refusal_why(&self, session_ref: &str, refusal: &StepRefusal) {
        let mut whys = self
            .step_refusal_whys
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if whys
            .get(session_ref)
            .is_some_and(|kept| kept.refusal == *refusal)
        {
            whys.remove(session_ref);
        }
    }

    /// A model step of run `run_id` went out to the model provider. A refused step's
    /// record against that run is dropped: the host sent the step again after the refusal
    /// (Claude Code resends a request its gateway refused), so not every attempt of the
    /// run was refused, and the run ends as its host reports it, not with the refusal. A
    /// run-limit stop is kept: the runner chose to end the run there, whatever went out
    /// before the host stopped. Reports whether a record was dropped.
    pub fn step_forwarded(&self, session_ref: &str, run_id: &str) -> Result<bool, Error> {
        // Every forwarded step lands here, and nearly all find no refusal: read before
        // taking the writer.
        let refused = self.store.read(session_ref, |tx| tx.step_refusal())?;
        if !refused
            .as_ref()
            .is_some_and(|refusal| refusal.run_id == run_id && !refusal.stops_at_run_limit())
        {
            return Ok(false);
        }
        let dropped = self.store.write(session_ref, |tx| {
            let current = tx.step_refusal()?;
            if current.is_none() || current != refused {
                return Ok(None);
            }
            tx.set_step_refusal(None, self.now())?;
            Ok(current)
        })?;
        let Some(dropped) = dropped else {
            return Ok(false);
        };
        self.forget_step_refusal_why(session_ref, &dropped);
        tracing::info!(target: "runner", session = session_ref, run = run_id,
            reason = %dropped.reason,
            "a refused step's record is dropped: a later step of its run went out");
        Ok(true)
    }

    /// A run of the session ended on a model provider's length refusal (`context_overflow`),
    /// which stated the request's size as `request_tokens` or stated none. When the
    /// session's plan names a compaction provider, the refusal is kept in the session's
    /// compaction state and the provider is asked for a smaller view at once
    /// (`compaction.ride`, `over_limit`, with the provider's count, never an estimate):
    /// no host sends the refused request again, so the next request is the next run's
    /// first, and it renders from the view the ride brings. On a task of its own: nothing
    /// waits on the ride, and no module call is made under the session's lock, which the
    /// caller holds.
    pub(crate) fn length_refused(&self, session_ref: &str, request_tokens: Option<u64>) {
        let Some(runner) = self.self_ref.upgrade() else {
            return;
        };
        let session_ref = session_ref.to_owned();
        tokio::spawn(async move {
            if let Err(refusal) = runner
                .ride_after_length_refusal(&session_ref, request_tokens)
                .await
            {
                tracing::warn!(target: "runner", session = %session_ref, code = %refusal.code,
                    refusal_message = %refusal.message,
                    "no ride followed a model provider's length refusal; the session's next request rides on it");
            }
        });
    }

    /// [`Self::length_refused`]'s work. A view the ride brings is handled exactly as one
    /// the provider hands over with `session.apply_view`: checked, kept as the latest, and
    /// applied at the session's next step boundary. When the ride brings none (no answer,
    /// a failed call, `setup_required` or `unknown_session`, or `nothing`), the refusal
    /// stays owed, and the session's next request rides on it again
    /// ([`crate::neutral::store::KeptRefusal`]).
    async fn ride_after_length_refusal(
        &self,
        session_ref: &str,
        request_tokens: Option<u64>,
    ) -> Result<(), Refusal> {
        let Some(session) = self.session(session_ref)? else {
            return Ok(());
        };
        if !self.implements_compaction_for(&session.harness) || session.compaction.is_none() {
            return Ok(());
        }
        let compaction = self
            .compaction()
            .expect("checked by implements_compaction_for");
        let managed = compaction
            .sessions
            .keep_length_refusal(session_ref, request_tokens)
            .await
            .map_err(unavailable)?;
        tracing::info!(target: "runner", session = %session_ref, ?request_tokens, managed,
            "a model provider refused a request as too long; the refusal is kept for the compaction provider");
        // A provider that doesn't manage the session yet is set up at its next step, which
        // rides then; a session whose host isn't running has no history to state.
        if !managed || session.host.is_none() {
            return Ok(());
        }
        let Some(mut facts) = self.compaction_facts(&session).await? else {
            return Ok(());
        };
        let route = self.compaction_route(&session, &facts)?;
        let route = self.ordered_ride_route(session_ref, route);
        let (rows, entries, _) = self.compaction_transcript(session_ref, &session).await?;
        facts.fills = self.step_fills(session_ref, &session.harness, &rows);
        let outcome = compaction
            .sessions
            .ride_after_refusal(
                session_ref,
                &facts,
                route.as_ref(),
                &entries,
                request_tokens,
            )
            .await
            .map_err(unavailable)?;
        let Some(view) = outcome.view else {
            return Ok(());
        };
        let version = view.version;
        let answer = self
            .compaction_answer_for(
                &facts.provider,
                session_ref,
                cortexkit_role_compaction::ops::SESSION_APPLY_VIEW,
                json!({ "view": view }),
            )
            .await?;
        // Kept for the next step boundary, or already applied by one meanwhile.
        let views = compaction
            .sessions
            .views(session_ref)
            .map_err(unavailable)?;
        let kept = views
            .pending
            .iter()
            .chain(views.applied.iter())
            .any(|view| view.version == version);
        tracing::info!(target: "runner", session = %session_ref, version, kept, %answer,
            "the ride after a length refusal brought a view");
        if kept {
            compaction
                .sessions
                .refusal_ride_brought_view(session_ref)
                .await
                .map_err(unavailable)?;
        }
        Ok(())
    }

    pub async fn ride_for_media(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        over: Vec<cortexkit_role_compaction::media::MediaOver>,
        held_at_ms: Option<u64>,
    ) -> Result<Option<super::media_limits::Answer>, Refusal> {
        if !self.implements_compaction_for(&session.harness) || session.compaction.is_none() {
            return Ok(None);
        }
        let compaction = self
            .compaction()
            .expect("checked by implements_compaction_for");
        let Some(mut facts) = self.compaction_facts(session).await? else {
            return Ok(None);
        };
        if !compaction
            .sessions
            .may_ride_for_media(session_ref, &facts)
            .map_err(unavailable)?
        {
            return Ok(None);
        }
        let route = self.compaction_route(session, &facts)?;
        let (rows, entries, _) = self.compaction_transcript(session_ref, session).await?;
        facts.fills = self.step_fills(session_ref, &session.harness, &rows);
        let route = self.ordered_ride_route(session_ref, route);
        let deadline = if held_at_ms.is_some() {
            crate::neutral::rides::DEADLINE_MS
        } else {
            crate::neutral::rides::REFUSAL_DEADLINE_MS
        };
        let outcome = compaction
            .sessions
            .media_ride(
                session_ref,
                &facts,
                route.as_ref(),
                &entries,
                over,
                deadline,
            )
            .await
            .map_err(unavailable)?;
        let Some(view) = outcome.and_then(|outcome| outcome.view) else {
            return Ok(None);
        };
        let version = view.version;
        let cut = crate::neutral::views::cut_through(&view).cloned();
        self.compaction_answer_for(
            &facts.provider,
            session_ref,
            cortexkit_role_compaction::ops::SESSION_APPLY_VIEW,
            json!({"view": view}),
        )
        .await?;
        let Some(at_ms) = held_at_ms else {
            return Ok(None);
        };
        let (_, entries, window) = self
            .compaction_transcript_as(session_ref, session, Read::Window(cut.as_deref()))
            .await?;
        let applied = compaction
            .sessions
            .apply_media_ride_view(session_ref, &facts, version, &entries, window.as_ref())
            .await
            .map_err(unavailable)?;
        if let Some(runner) = self.self_ref.upgrade() {
            runner.compaction_wrote(session_ref);
        }
        if let Some((plan, render_epoch)) = applied {
            let estimate = crate::neutral::plan::request_tokens_sized(
                &entries,
                &plan,
                None,
                Default::default(),
            );
            compaction
                .sessions
                .rendered_from(session_ref, at_ms, &entries, plan.shown(&entries), estimate)
                .await
                .map_err(unavailable)?;
            return Ok(Some(super::media_limits::Answer::View {
                plan,
                render_epoch,
                view_version: version,
                media_notes: Vec::new(),
            }));
        }
        Ok(None)
    }

    pub fn media_refused(
        &self,
        session_ref: &str,
        over: cortexkit_role_compaction::media::MediaOver,
    ) {
        let Some(runner) = self.self_ref.upgrade() else {
            return;
        };
        let reference = session_ref.to_owned();
        tokio::spawn(async move {
            let ride = async {
                let _activity = runner
                    .move_activity(&reference, crate::agent_data::freeze::Work::Compaction)?;
                if let Some(session) = runner.session(&reference)? {
                    runner
                        .ride_for_media(&reference, &session, vec![over], None)
                        .await?;
                }
                Ok::<_, Refusal>(())
            };
            if let Err(refusal) = ride.await {
                tracing::warn!(target: "compaction", session = %reference, error = %refusal.message,
                    "compaction ride after provider media refusal failed");
            }
        });
    }

    /// One call of the session's compaction provider on its `compaction-runner/v1` route.
    /// Only the provider the session's applied plan names may call it (W2.5).
    pub async fn compaction_serve(
        &self,
        binding: &Binding,
        method: &str,
        params: Value,
    ) -> Result<Value, Refusal> {
        let started = std::time::Instant::now();
        // What the read asked for, taken before the request is handed on: its kind, how
        // many messages or part numbers it names, and an `after` read's own entry limit.
        // The provider chooses all three, so the line shows what it asks of the runner.
        let asked = (method == cortexkit_role_compaction::ops::SESSION_ENTRIES)
            .then(|| crate::neutral::serve::selection(method, &params));
        let answer = self.compaction_answer(binding, method, params).await?;
        if let Some(asked) = asked {
            let session = binding.session_ref().unwrap_or_default();
            let entries = answer["entries"].as_array().map_or(0, Vec::len);
            let count = |n: Option<u64>| n.map_or_else(|| "-".to_owned(), |n| n.to_string());
            tracing::info!(target: "compaction", session = %session,
                elapsed_ms = crate::logging::elapsed_ms(started), entries,
                select = asked.kind,
                named = %count(asked.named.map(|n| n as u64)),
                limit = %count(asked.limit),
                "session.entries page served");
        }
        // A provider reads the applied view back to learn what the runner renders from.
        // A refused read is logged where it is refused; this line is the served one, so
        // "the provider asked and was answered" can be told from "it never asked".
        if method == cortexkit_role_compaction::ops::SESSION_APPLIED_VIEW {
            tracing::info!(target: "compaction",
                session = %binding.session_ref().unwrap_or_default(),
                elapsed_ms = crate::logging::elapsed_ms(started),
                version = answer["view"]["version"].as_u64(),
                "session.applied_view served");
        }
        Ok(answer)
    }

    /// [`Self::compaction_serve`]'s answer.
    async fn compaction_answer(
        &self,
        binding: &Binding,
        method: &str,
        params: Value,
    ) -> Result<Value, Refusal> {
        let caller = match binding.attested() {
            Some(Principal::Reserved { module_id }) => module_id.clone(),
            _ => return Err(not_permitted("provider_mismatch")),
        };
        let session_ref = binding.session_ref()?;
        self.compaction_answer_for(&caller, &session_ref, method, params)
            .await
    }

    /// [`Self::compaction_answer`] for a call module `caller` makes on session
    /// `session_ref`'s route. A view a ride answered goes through here too, as a
    /// `session.apply_view` call of the provider that answered it.
    async fn compaction_answer_for(
        &self,
        caller: &str,
        session_ref: &str,
        method: &str,
        params: Value,
    ) -> Result<Value, Refusal> {
        let caller = caller.to_owned();
        let session_ref = session_ref.to_owned();
        let session = self
            .session(&session_ref)?
            .ok_or_else(|| not_permitted("session_not_held"))?;
        match &session.compaction {
            None => return Err(not_permitted("no_compaction_item")),
            Some(item) if !crate::module_identity::same_module(&item.provider, &caller) => {
                return Err(not_permitted("provider_mismatch"))
            }
            Some(_) => {}
        }
        if !self.implements_compaction_for(&session.harness) {
            return Err(not_permitted("session_not_held"));
        }
        let facts = self
            .compaction_facts(&session)
            .await?
            .ok_or_else(|| not_permitted("no_compaction_item"))?;
        // Only reads and views read the transcript: the window first. Reads before it
        // fetch just their named messages through the index; a view is never checked over
        // history before its window.
        let reads = matches!(
            method,
            cortexkit_role_compaction::ops::SESSION_ENTRIES
                | cortexkit_role_compaction::ops::SESSION_APPLY_VIEW
        );
        // A view handed over is checked over the window after its own cut when the
        // session holds no window yet, rather than over the whole transcript.
        let view = (method == cortexkit_role_compaction::ops::SESSION_APPLY_VIEW)
            .then(|| {
                serde_json::from_value::<cortexkit_role_compaction::view::View>(
                    params["view"].clone(),
                )
                .ok()
            })
            .flatten();
        let cut = view
            .as_ref()
            .and_then(|view| crate::neutral::views::cut_through(view).cloned());
        // Refused before its window is read: that would be everything behind an old cut.
        if let Some(view) = view.as_ref().filter(|view| view.verify()) {
            if let Some(refusal) = self
                .cuts_before_host_compaction(&session_ref, &session, view)
                .await?
            {
                return Ok(self.view_refused_answer(&session_ref, view.version, refusal));
            }
        }
        let window_started = std::time::Instant::now();
        // The window's messages are kept beside its entries: a read reaching back before
        // the window takes what the cut's entry needs from them ([`before`]).
        let (window_rows, entries, window) = if reads {
            self.compaction_transcript_as(&session_ref, &session, Read::Window(cut.as_deref()))
                .await?
        } else {
            (Vec::new(), Vec::new(), None)
        };
        let window_ms = crate::logging::elapsed_ms(window_started);
        let compaction = self
            .compaction()
            .expect("checked by implements_compaction_for");
        let wire = |refusal: cortexkit_role_compaction::wire::Refusal| {
            Refusal::new(&refusal.code, &refusal.message, refusal.detail)
        };
        // A view whose edit names an entry at or before its own cut is never applied:
        // the cut hides that entry, and checking the edit would need history before the
        // window. Its answer says which edit (`edit_before_cut`).
        if let Some(view) = view.as_ref().filter(|view| view.verify()) {
            if let Some((index, mid)) = self
                .edit_before_cut(&session_ref, &session, view, &entries, window.as_ref())
                .await?
            {
                return Ok(self.view_refused_answer(
                    &session_ref,
                    view.version,
                    crate::neutral::views::edit_before_cut_refusal(index, &mid),
                ));
            }
        }
        let applying = method == cortexkit_role_compaction::ops::SESSION_APPLY_VIEW;
        if let Some(view) = view.as_ref().filter(|view| view.verify()) {
            let views = compaction
                .sessions
                .views(&session_ref)
                .map_err(unavailable)?;
            if let Some(border) = &views.border {
                if self
                    .cuts_closed_history(&session_ref, &session, border, view)
                    .await?
                {
                    return Ok(self.view_refused_answer(
                        &session_ref,
                        view.version,
                        crate::neutral::views::cut_before_border(border),
                    ));
                }
            }
        }
        let move_activity = applying
            .then(|| self.move_activity(&session_ref, crate::agent_data::freeze::Work::Write))
            .transpose()?;
        let served = compaction
            .sessions
            .serve(
                &session_ref,
                &facts,
                &caller,
                method,
                params.clone(),
                &entries,
                window.as_ref(),
            )
            .await
            .map_err(wire)?;
        drop(move_activity);
        if let Some(answer) = served {
            if method == cortexkit_role_compaction::ops::SESSION_ENTRIES {
                self.read_answered(&session_ref);
            }
            return Ok(answer);
        }
        // The window couldn't answer. A read naming entries before the window is answered
        // from just those entries, read from the host one by one ([`before`]), and the
        // window's; each is logged with what it read.
        let selection = crate::neutral::serve::selection(method, &params);
        let reason = "only a read can name what it needs before the window";
        if let Some(base) = window
            .as_ref()
            .filter(|_| method == cortexkit_role_compaction::ops::SESSION_ENTRIES)
        {
            let before_started = std::time::Instant::now();
            let beside = before::Window {
                entries: &entries,
                rows: &window_rows,
                base,
            };
            let declared = compaction.sessions.numbers_unknown_declared(&session_ref);
            match self
                .read_before_window(&session_ref, &session, &params, &beside, declared)
                .await
            {
                Ok(read) => {
                    if let Some(answer) = compaction
                        .sessions
                        .serve(
                            &session_ref,
                            &facts,
                            &caller,
                            method,
                            params.clone(),
                            &read.entries,
                            None,
                        )
                        .await
                        .map_err(wire)?
                    {
                        tracing::info!(target: "compaction", session = %session_ref, method,
                            select = selection.kind, named = selection.named,
                            after_ordinal = selection.after_ordinal, limit = selection.limit,
                            base_ordinal = base.ordinal, base_checkpoint = base.checkpoint,
                            window_ms, before_ms = crate::logging::elapsed_ms(before_started),
                            messages = read.messages,
                            "a compaction call read only the messages it needs before the window");
                        self.read_answered(&session_ref);
                        return Ok(answer);
                    }
                    return Err(self.read_failed(
                        &session_ref,
                        &selection,
                        "the entries read before the window didn't answer it",
                        &params,
                    ));
                }
                Err(before::NotRead::Failed(why)) => {
                    return Err(self.read_failed(&session_ref, &selection, why, &params));
                }
                Err(before::NotRead::Invalid(refusal)) => return Err(wire(refusal)),
                Err(before::NotRead::Sealed(refusal)) => return Err(refusal),
                Err(before::NotRead::NumbersUnknown { tags }) => {
                    tracing::info!(target: "compaction", session = %session_ref, method,
                        select = selection.kind, named = selection.named,
                        after_ordinal = selection.after_ordinal, declared,
                        "a read before the window was refused: it reaches history whose part numbers can't be placed");
                    return Err(numbers_unknown(tags));
                }
                // A read never reads the whole transcript for want of part numbers.
                Err(before::NotRead::Filling) => {
                    tracing::info!(target: "compaction", session = %session_ref, method,
                        select = selection.kind, after_ordinal = selection.after_ordinal,
                        waited_ms = crate::logging::elapsed_ms(before_started),
                        "a read before the window was refused: the session's old part numbers are still being filled");
                    self.number_fill_refused(&session_ref);
                    return Err(index_filling());
                }
            }
        }
        if method == cortexkit_role_compaction::ops::SESSION_ENTRIES {
            return Err(self.read_failed(&session_ref, &selection, reason, &params));
        }
        // A view the window can't check names a message outside it: one at or before its
        // own cut, or one the session's path doesn't hold. It is refused, never checked
        // over history before the window.
        drop(window_rows);
        let Some(view) = view else {
            return Err(unavailable("the window didn't answer the call"));
        };
        // A cut before the window into history whose part numbers can't be placed cuts
        // before the newest such message: the refusal names that message, as it would
        // over the whole history (`cut_before_numbers`).
        let outside = crate::neutral::views::first_outside(&view, &entries, window.as_ref());
        let unknown = match (&outside, facts.unknown_through.as_deref()) {
            (Some((_, mid)), Some(unknown)) if cut.as_deref() == Some(mid.as_str()) => {
                let line = self.whole_line(&session_ref, &session).await?;
                let at = self.indexed_ordinal(&session_ref, &session, &line, mid)?;
                let through = self.indexed_ordinal(&session_ref, &session, &line, unknown)?;
                matches!((at, through), (Some(at), Some(through)) if at < through)
                    .then(|| unknown.to_owned())
            }
            _ => None,
        };
        let refusal = match (outside, unknown) {
            (_, Some(unknown_through)) => {
                cortexkit_role_compaction::view::ViewRefusal::CutBeforeNumbers { unknown_through }
            }
            (Some((index, mid)), None) => {
                self.outside_refusal(
                    &session_ref,
                    &session,
                    &view,
                    index,
                    &mid,
                    &entries,
                    window.as_ref(),
                )
                .await?
            }
            (None, None) => cortexkit_role_compaction::view::ViewRefusal::UnknownMessage {
                mid: cut.unwrap_or_default(),
            },
        };
        tracing::info!(target: "compaction", session = %session_ref, method,
            select = selection.kind, base_ordinal = window.as_ref().map(|base| base.ordinal),
            base_checkpoint = window.as_ref().map(|base| base.checkpoint), window_ms,
            "a view names a message outside the window; it is refused without reading history before the window");
        let answer = self.view_refused_answer(&session_ref, view.version, refusal);
        Ok(answer)
    }
}

/// A SHA-256 checksum of a request's system text and tool definitions, which tells two
/// requests handed the same ones apart from requests handed different ones.
fn surface_checksum(system: &str, tools: &Value) -> [u8; 32] {
    use sha2::Digest;
    let mut checksum = sha2::Sha256::new();
    // The system text's length first, so no text moved from one to the other matches.
    checksum.update((system.len() as u64).to_le_bytes());
    checksum.update(system.as_bytes());
    checksum.update(tools.to_string().as_bytes());
    checksum.finalize().into()
}

/// Prefer the model-family counts; without its tokenizer, estimate only the offered
/// text, never the registration metadata stored alongside a tool definition.
fn request_tokens(counts: Option<SurfaceCounts>, system: &str, tools: &Value) -> u64 {
    counts.map_or_else(
        || {
            let bytes = tools
                .as_array()
                .into_iter()
                .flatten()
                .map(|tool| crate::neutral::session::offered(tool).to_string().len())
                .sum::<usize>();
            u64::try_from((system.len() + bytes) / 4).unwrap_or(u64::MAX)
        },
        |counts| counts.system.saturating_add(counts.tools),
    )
}

/// The refusal for a message that can't be read as an entry.
fn transcript_unreadable(unreadable: crate::neutral::Unreadable) -> Refusal {
    Refusal::new(
        "transcript_unreadable",
        &format!(
            "message {} can't be read as an entry: {}",
            unreadable.message, unreadable.reason
        ),
        Some(json!({"mid": unreadable.message})),
    )
}

/// Whether `error`, a run's stored error, is a model provider's length refusal
/// (`context_overflow`), and if so the request's size the provider stated in its message,
/// `None` inside when it stated none (Claude Code keeps only `Prompt is too long`).
pub(super) fn length_refusal_of(error: Option<&Value>) -> Option<Option<u64>> {
    let error = error?;
    (error["provider_code"] == cortexkit_role_llm_runner::errors::provider_codes::CONTEXT_OVERFLOW)
        .then(|| {
            error["message"]
                .as_str()
                .and_then(crate::neutral::length_refusal::parse)
                .and_then(|refusal| refusal.request_tokens)
        })
}

/// The notice origin of each delivered message, from the sends that delivered them. A send
/// with a template, `keep` or a counted `notice` mark is a notice, whoever sent it: `keep`
/// (llm-runner `notice_keep`) carries the person's own words, which a compaction provider must
/// never drop on its own, so its origin has `keep`; `notice` (llm-runner `message_marks`) is
/// the owner's own automatic message, such as an inbox bundle. The `notice` mark counts only
/// on a send whose record says so (`SendRecord::notice_maps`).
///
/// Without any of them a message is a turn of the person's when the session's owner sent it
/// or an app did for the person, and otherwise a notice of the module that sent it. A
/// provider leaves notices out of its summaries as the person's words, so a person's message
/// must never become one.
///
/// A host can join several sends into one stored message. With a turn of the person's among
/// them it is no notice, and one kept notice keeps the whole message.
pub(super) fn notice_origins(
    owner: Option<&str>,
    delivered: Vec<super::store::DeliveredMessage>,
) -> HashMap<String, cortexkit_role_compaction::read::NoticeOrigin> {
    let mut notices: HashMap<String, cortexkit_role_compaction::read::NoticeOrigin> =
        HashMap::new();
    let mut persons_turns = HashSet::new();
    for message in delivered {
        let Some(sender) = message.sender else {
            continue;
        };
        let marked = message.template.is_some() || message.keep || message.notice;
        let persons = message.from_app
            || owner.is_some_and(|owner| crate::module_identity::same_module(owner, &sender));
        if persons && !marked {
            notices.remove(&message.mid);
            persons_turns.insert(message.mid);
            continue;
        }
        if persons_turns.contains(&message.mid) {
            continue;
        }
        let kept = notices.get(&message.mid).is_some_and(|origin| origin.keep);
        let mut origin = cortexkit_role_compaction::read::NoticeOrigin::new(sender)
            .with_keep(message.keep || kept);
        if let Some(template) = message.template {
            origin = origin.with_template(template);
        }
        notices.insert(message.mid, origin);
    }
    notices
}

/// Without a routed output cap, reserve the model's output limit, but never more than
/// half its window. Some catalogs give a model an output limit as large
/// as its window (for example a 262,144-token window and output limit); reserving all
/// of it would leave no room for history. The host fits each request's output limit
/// to the room the prompt leaves, so a reply can still use more when there is room.
pub(crate) fn output_reserve(context_window: u64, output_limit: u64) -> u64 {
    output_limit.min(context_window / 2)
}

/// A rough token count of a request carrying `entries`: their full detail at four bytes
/// a token. Only the over-limit ride uses it, which the provider checks against its
/// own counts.
#[cfg(test)]
mod reserve_tests {
    /// A model's output limit is its reserve, unless it would take more than half the
    /// window.
    #[test]
    fn the_reserve_never_takes_more_than_half_the_window() {
        assert_eq!(super::output_reserve(1_000_000, 128_000), 128_000);
        assert_eq!(super::output_reserve(200_000, 64_000), 64_000);
        assert_eq!(super::output_reserve(262_144, 262_144), 131_072);
    }
}

#[cfg(test)]
mod notice_tests {
    use cortexkit_role_compaction::read::NoticeOrigin;

    /// One message a module's send delivered.
    fn delivered(
        mid: &str,
        sender: Option<&str>,
        template: Option<&str>,
        keep: bool,
        notice: bool,
    ) -> super::super::store::DeliveredMessage {
        super::super::store::DeliveredMessage {
            mid: mid.to_owned(),
            sender: sender.map(str::to_owned),
            template: template.map(str::to_owned),
            keep,
            notice,
            from_app: false,
        }
    }

    /// The owner's plain prompts are turns; a module's send, or any template send, is
    /// a notice naming its sender and template.
    #[test]
    fn only_sends_other_than_the_owners_prompts_are_notices() {
        let owner = Some("prefrontal-core");
        let delivered = vec![
            delivered("turn", owner, None, false, false),
            delivered("owner_template", owner, Some("wake"), false, false),
            delivered("reminder", Some("magic-context"), None, false, false),
            delivered("unknown", None, None, false, false),
            // The owner's notice it kept: the person's own words, which a provider must
            // never drop on its own. A record from before `notice_maps` reads its notice
            // mark as absent; one accepted since reads it too, and maps the same.
            delivered("kept", owner, None, true, false),
            delivered("kept_since", owner, None, true, true),
        ];
        let notices = super::notice_origins(owner, delivered);
        assert_eq!(notices.len(), 4, "{notices:?}");
        assert_eq!(notices["owner_template"].template.as_deref(), Some("wake"));
        assert_eq!(notices["reminder"].sender, "magic-context");
        assert_eq!(notices["reminder"].template, None);
        assert!(!notices["reminder"].keep && !notices["owner_template"].keep);
        let kept = NoticeOrigin::new("prefrontal-core").with_keep(true);
        assert_eq!(notices["kept"], kept);
        assert_eq!(notices["kept_since"], kept);
    }

    /// What a person typed in an app stays the person's turn, although the module behind the
    /// apps sent it. A mark still makes it a notice.
    #[test]
    fn a_message_an_app_sent_for_a_person_is_no_notice() {
        let app = |mid, template, keep, notice| super::super::store::DeliveredMessage {
            from_app: true,
            ..delivered(mid, Some("occipital"), template, keep, notice)
        };
        let notices = super::notice_origins(
            Some("prefrontal-core"),
            vec![
                app("typed", None, false, false),
                app("template", Some("wake"), false, false),
                app("kept", None, true, false),
                app("marked", None, false, true),
                delivered("module", Some("occipital"), None, false, false),
            ],
        );
        let mut found: Vec<_> = notices.keys().map(String::as_str).collect();
        found.sort_unstable();
        assert_eq!(found, ["kept", "marked", "module", "template"]);
    }

    /// A host that stores several sends as one message: the person's own turn wins over any
    /// notice in it, whichever came first, and a kept notice isn't lost to a later plain one.
    #[test]
    fn a_message_of_several_sends_is_a_notice_only_without_a_persons_turn() {
        let owner = Some("prefrontal-core");
        let inbox = |mid| delivered(mid, owner, None, false, true);
        let notices = super::notice_origins(
            owner,
            vec![
                delivered("turn_first", owner, None, false, false),
                inbox("turn_first"),
                inbox("turn_last"),
                delivered("turn_last", owner, None, false, false),
                delivered("kept_first", owner, None, true, true),
                inbox("kept_first"),
                inbox("notices"),
                inbox("notices"),
            ],
        );
        assert_eq!(notices.len(), 2, "{notices:?}");
        assert!(notices["kept_first"].keep);
        assert!(!notices["notices"].keep);
    }

    /// An owner's send marked `notice` whose mark counts, such as core's inbox bundle,
    /// is a notice naming the owner (and its template, when it has one), not kept. The
    /// same send with its mark not counted (its record is older than `notice_maps`)
    /// stays the owner's turn, as does an unmarked one.
    #[test]
    fn an_owners_send_marked_notice_is_a_notice_naming_the_owner() {
        let owner = Some("prefrontal-core");
        let delivered = vec![
            delivered("inbox", owner, None, false, true),
            delivered("inbox_template", owner, Some("inbox"), false, true),
            delivered("older_inbox", owner, None, false, false),
            delivered("turn", owner, None, false, false),
        ];
        let notices = super::notice_origins(owner, delivered);
        assert_eq!(
            notices.get("inbox"),
            Some(&NoticeOrigin::new("prefrontal-core"))
        );
        assert_eq!(
            notices.get("inbox_template"),
            Some(&NoticeOrigin::new("prefrontal-core").with_template("inbox"))
        );
        assert_eq!(notices.get("older_inbox"), None, "{notices:?}");
        assert_eq!(notices.get("turn"), None, "{notices:?}");
    }
}

#[cfg(test)]
mod arrival_tests;
pub(super) mod before;
#[cfg(test)]
mod before_tests;
#[cfg(test)]
mod cost_tests;
#[cfg(test)]
mod first_view_tests;
mod gone;
#[cfg(test)]
mod gone_tests;
pub(super) mod left_places;
#[cfg(test)]
mod marker_refusal_tests;
mod notes;
pub mod number_fill;
#[cfg(any(test, feature = "test-seams"))]
pub mod number_fill_tests;
#[cfg(test)]
mod number_reads_tests;
#[cfg(test)]
mod number_unknown_tests;
#[cfg(test)]
mod number_wake_tests;
pub(crate) mod numbers;
mod omissions;
#[cfg(test)]
mod omissions_tests;
#[cfg(test)]
mod pi_seal_tests;
pub(crate) mod read_retry;
#[cfg(test)]
mod render_failed_tests;
#[cfg(test)]
mod reuse_tests;
#[cfg(any(test, feature = "test-seams"))]
pub mod rig;
#[cfg(test)]
mod speaks_for_tests;
#[cfg(test)]
mod stopped_tests;
#[cfg(test)]
mod surface_tests;
#[cfg(test)]
mod tag_lookup_tests;
#[cfg(test)]
pub(in crate::runner) mod undo_tests;
#[cfg(test)]
mod view_window_tests;
mod waits;

/// A Setup a step's request asked for sends, once answered `ready`, the notice it leaves
/// owed, with no further write needed.
#[cfg(test)]
mod setup_notice_tests {
    use crate::RunnerAssembly;
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use serde_json::{json, Value};

    use super::rig::{mid, Shape, WindowHost};
    use crate::compaction::client::{Client, Error as ClientError, ModuleRoutes, Transport};
    use crate::neutral::provider::{CallError, Route};
    use crate::neutral::route::SessionRoutes;
    use crate::runner::tests::{fixture, owner};
    use crate::runner::{Compacting, Runner};

    /// A compaction provider whose Setup answers `ready` only once let go, and which
    /// keeps every notice it receives.
    #[derive(Default)]
    struct Provider {
        setups: AtomicUsize,
        release: tokio::sync::Notify,
        notices: Mutex<Vec<Value>>,
    }

    struct SessionRoute(Arc<Provider>);
    #[async_trait::async_trait]
    impl Route for SessionRoute {
        async fn call(&self, body: Vec<u8>, _: Duration) -> Result<Vec<u8>, CallError> {
            let call: Value = serde_json::from_slice(&body).unwrap();
            let answer = match call["method"].as_str() {
                Some("compaction.setup") => {
                    self.0.setups.fetch_add(1, Ordering::SeqCst);
                    self.0.release.notified().await;
                    json!({"answer": "ready"})
                }
                Some("compaction.notice") => {
                    self.0.notices.lock().unwrap().push(call["params"].clone());
                    json!({"answer": "received"})
                }
                Some("compaction.ride") => json!({"answer": "nothing"}),
                _ => return Err(CallError::Failed("not scripted".into())),
            };
            Ok(answer.to_string().into_bytes())
        }
    }

    struct ModuleRoute;
    #[async_trait::async_trait]
    impl Transport for ModuleRoute {
        async fn request(&self, _: Vec<u8>, _: Duration) -> Result<Vec<u8>, ClientError> {
            Err(ClientError::Unavailable)
        }
    }

    struct Routes(Arc<Provider>);
    impl ModuleRoutes for Routes {
        fn client(&self, _: &str, _: Option<&crate::management::SessionScope>) -> Client {
            Client::new(Arc::new(ModuleRoute))
        }
    }
    impl SessionRoutes for Routes {
        fn compaction(
            &self,
            _: &str,
            _: &str,
            _: &str,
            _: crate::management::SessionScope,
        ) -> Box<dyn Route> {
            Box::new(SessionRoute(self.0.clone()))
        }
        fn hooks(
            &self,
            provider: &str,
            harness: &str,
            session: &str,
            scope: crate::management::SessionScope,
        ) -> Box<dyn Route> {
            self.compaction(provider, harness, session, scope)
        }
    }

    /// Waits up to five seconds for `done`.
    async fn until(what: &str, done: impl Fn() -> bool) {
        for _ in 0..500 {
            if done() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("timed out waiting for {what}");
    }

    /// A write that comes while a step's Setup is being answered finds the provider not
    /// managing the session yet, so its notice sends nothing. Once Setup is answered
    /// `ready`, the notice it left owed goes without waiting for another write, and it
    /// carries that write.
    #[tokio::test]
    async fn a_write_during_a_steps_setup_is_noticed_once_setup_is_ready() {
        let shape = Shape::Opencode2;
        let f = fixture();
        let owner = owner();
        f.call(
            &owner,
            "session.send",
            json!({"prompt": "hello there", "send_id": "first",
                "model": {"provider": "anthropic", "model": "claude-opus-5"}}),
        )
        .await
        .unwrap();
        let mut session = f
            .runner
            .session(&owner.session_ref().unwrap())
            .unwrap()
            .unwrap();
        let mut binding = owner;
        binding.identity.harness = shape.harness().into();
        let key = binding.session_ref().unwrap();
        session.harness = shape.harness().into();
        session.key = "window-host".into();
        session.lineage_generation = 1;
        session.lineage = crate::runner::lineage::lineage_id(&key, 1);
        session.launch.session_ref = key.clone();
        session.compaction = Some(crate::neutral::session::Item {
            provider: "magic-context".into(),
            preset: "head".into(),
            params: Default::default(),
            composition: Default::default(),
        });
        f.runner
            .store
            .write(&key, |tx| tx.put_session(&session, 1_000_000))
            .unwrap();
        let host = Arc::new(WindowHost::default());
        *host.rows.lock().unwrap() = shape.turns(0, 1, 1, 1_000);
        let tick = f.clock.clone();
        let runner = Runner::with_hosts_and_clock(
            f.store.clone(),
            crate::high_water::test_handle(&f.store),
            f.ledger.clone(),
            BTreeMap::from([(
                shape.harness().to_owned(),
                host.clone() as Arc<dyn crate::runner::host::Host>,
            )]),
            None,
            Arc::new(move || tick.load(Ordering::SeqCst)),
        )
        .unwrap();
        let provider = Arc::new(Provider::default());
        let routes = Arc::new(Routes(provider.clone()));
        runner.set_compaction(Arc::new(Compacting {
            sessions: crate::neutral::session::Compaction::new(
                crate::neutral::store::CompactionStore::open(f.store.clone()).unwrap(),
            ),
            routes: routes.clone(),
            modules: routes,
            last_requests: Default::default(),
            notices: Default::default(),
            moved_views: None,
        }));

        let step = tokio::spawn({
            let (runner, key) = (runner.clone(), key.clone());
            async move {
                runner
                    .compaction_step(
                        &key,
                        "surface",
                        Some(("system", &serde_json::json!([]))),
                        Some(10_000),
                        None,
                    )
                    .await
                    .map(|plan| plan.is_some())
            }
        });
        until("the step's Setup", || {
            provider.setups.load(Ordering::SeqCst) == 1
        })
        .await;
        // The host stores a new message and the runner hears of it while Setup is out.
        let newest = {
            let mut rows = host.rows.lock().unwrap();
            let n = rows.len();
            rows.extend(shape.prompt(n, 3_000));
            mid(n)
        };
        runner.compaction_wrote(&key);
        let compaction = runner.compaction().unwrap();
        until("the write's notice run to end", || {
            !compaction.notices.0.lock().unwrap().contains_key(&key)
        })
        .await;
        assert!(provider.notices.lock().unwrap().is_empty());

        provider.release.notify_one();
        assert!(step.await.unwrap().unwrap());
        until("a notice", || !provider.notices.lock().unwrap().is_empty()).await;
        let notices = provider.notices.lock().unwrap().clone();
        assert_eq!(notices.len(), 1, "{notices:#?}");
        assert_eq!(notices[0]["newest"]["mid"], newest, "{notices:#?}");
    }
}

/// The part numbers a request shows, by message id and part id.
struct ShownParts(BTreeMap<(String, String), u64>);

impl super::delivery::PartNumbers for ShownParts {
    fn number_of(&self, mid: &str, part: &str) -> Option<u64> {
        self.0.get(&(mid.to_owned(), part.to_owned())).copied()
    }
}

/// How a step or a provider call reads the session's transcript.
#[derive(Clone, Copy)]
enum Read<'a> {
    /// The window after the stored cut; without one, after this cut, or the applied or
    /// pending view's, or after the session's anchor or move, or from the session's start
    /// before its first cut.
    Window(Option<&'a str>),
    /// What the session's next model request renders: [`Self::Window`], except that a
    /// session no move or written marker cut, with no view, is read from its start,
    /// since its request carries its whole history.
    Render,
}

/// One pass of [`Runner::compaction_read`]: what it read, or that it dropped a view and
/// reads again.
enum Pass {
    Read(TranscriptRead),
    Again,
}

/// What a pass found to read the window from: the host's rows after a cut (or from the
/// session's start), still to be mapped, or a window already mapped and numbered.
enum Found {
    Rows(Vec<Row>, Option<WindowBase>),
    Mapped(Vec<Row>, Vec<Entry>, WindowBase),
}

/// What [`Runner::compaction_read`] read: the host's messages, their numbered entries,
/// where the window starts (`None` for the session's start), and the size of each
/// entry's parts when the entries come from the session's kept window.
struct TranscriptRead {
    rows: Vec<Row>,
    entries: Vec<Entry>,
    window: Option<WindowBase>,
    sizes: Option<PartSizes>,
}

#[cfg(test)]
mod prefrontal_alias_tests {
    use super::*;

    fn plain(mid: &str, sender: &str, notice: bool) -> super::super::store::DeliveredMessage {
        super::super::store::DeliveredMessage {
            mid: mid.into(),
            sender: Some(sender.into()),
            notice,
            ..Default::default()
        }
    }

    #[test]
    fn prefrontal_plain_owner_prompts_are_not_notices_after_the_rename() {
        for (owner, sender) in [
            ("prefrontal-core", "prefrontal"),
            ("prefrontal", "prefrontal-core"),
        ] {
            assert!(notice_origins(Some(owner), vec![plain("plain", sender, false)]).is_empty());
            let notices = notice_origins(Some(owner), vec![plain("marked", sender, true)]);
            assert_eq!(
                notices.get("marked"),
                Some(&cortexkit_role_compaction::read::NoticeOrigin::new(sender))
            );
            assert!(!notice_origins(Some("other"), vec![plain("plain", sender, false)]).is_empty());
        }
    }
}
