//! The contract's move calls (llm-runner §9.29 and §9.31.4) for moves between the harnesses of
//! this module: `freeze`, `export`, `import` and `abort` with a `move_id`, `release_package`,
//! `sealed_history.leave` and `sealed_history.release_part`.
//!
//! They drive the same move as the calls without `move_id`: the same hold on the source, the
//! same recorded intent, staging, publishing and start. What they add is the list of sealed
//! parts that stays behind, and an answer that is kept under its `request_key`, so that a
//! coordinator can repeat any call, also after a restart of this module.
//!
//! All of it is served only while the deployment keeps sealed history
//! ([`Runner::closed_files`]). Without it each of these requests gets the answer it always got.

use super::{
    app::admit_session_route, border, files, first_view, invalid, moving, package, source, state,
    unavailable, waiting::Waiting, Direction, Refusal, Runner, Translate, ABORT, ANTIGRAVITY,
    CLAUDE_CODE, FREEZE, OPENCODE2,
};
use crate::private_fs;
use crate::runner::{
    closed::seal::ForMove,
    host::PI,
    read::RunMeta,
    store::{
        sealed_moves::{self, Frozen, Package, SealedMove},
        Tx,
    },
    Binding, SendRecord, SendState, SessionRecord,
};
use base64::{engine::general_purpose::STANDARD, Engine};
use cortexkit_role_compaction::read::Role;
use cortexkit_role_llm_runner::{
    awaits::RunAwaits,
    errors::{self, SealedHistoryRefusal},
    harness_move::{
        valid_harness_name, Compaction, Decoder, Encoder, Header, MediaTotals, Model, Source,
        Through,
    },
    live::run_reasons::SPEND_LIMIT,
    ops,
    run::RunReason,
    sealed::{
        check_parts, check_successor, ExportAnswer, ExportMedia, ExportRequest, FreezeAnswer,
        FreezeRequest, FreezeSealedAnswer, FreezeThrough, ImportReply, ImportRequest, LeaveRequest,
        ReleasePartRequest, SealedPart, SealedParts, SealingProgress,
    },
    send::delivered_as,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Value};
use std::{io::BufReader, path::PathBuf, time::Duration};
use subc_protocol::Principal;
use thalamus_harness_support::MODULE_ID;

/// How long a package is kept when nobody releases it.
const PACKAGE_KEPT: Duration = Duration::from_secs(24 * 60 * 60);
/// The package's own folder inside its move's, and its file there.
const PACKAGE_FOLDER: &str = "package";
const PACKAGE_FILE: &str = "package.jsonl";
/// How far back `fits` looks for the chat's newest reply.
const REPLIES_BACK: u64 = 8;
/// The route that `release_part` answers are kept under: the call names no session.
const NO_SESSION: &str = "";

/// The calls of this contract section that no request without sealed history ever used.
const NEW: &[&str] = &[
    ops::HARNESS_MOVE_EXPORT,
    ops::HARNESS_MOVE_IMPORT,
    ops::HARNESS_MOVE_PACKAGE_PAGE,
    ops::HARNESS_MOVE_MEDIA_PAGE,
    ops::HARNESS_MOVE_RELEASE_PACKAGE,
    ops::SEALED_HISTORY_LEAVE,
    ops::SEALED_HISTORY_RELEASE_PART,
    first_view::METHOD,
];

/// What a runner that keeps sealed history adds to its operations in `role.describe`.
pub(in crate::runner) const SERVED: &[&str] = &[
    ops::HARNESS_MOVE_FREEZE,
    ops::HARNESS_MOVE_EXPORT,
    ops::HARNESS_MOVE_IMPORT,
    ops::HARNESS_MOVE_ABORT,
    ops::HARNESS_MOVE_PACKAGE_PAGE,
    ops::HARNESS_MOVE_MEDIA_PAGE,
    ops::HARNESS_MOVE_RELEASE_PACKAGE,
    ops::SEALED_HISTORY_LEAVE,
    ops::SEALED_HISTORY_RELEASE_PART,
    first_view::METHOD,
];

/// The new call that `body` makes. The caller serves it only when the runner
/// [keeps sealed history](Runner::serves_sealed_history).
pub fn operation(body: &[u8]) -> Option<&'static str> {
    #[derive(Deserialize)]
    struct Method<'a> {
        #[serde(borrow)]
        method: &'a str,
    }
    let method = serde_json::from_slice::<Method<'_>>(body).ok()?.method;
    NEW.iter().copied().find(|new| *new == method)
}

pub(super) fn refusal(refusal: SealedHistoryRefusal, message: &str) -> Refusal {
    Refusal::new(&refusal.code, message, refusal.detail)
}

pub(super) fn not_permitted() -> Refusal {
    Refusal::new(
        errors::HARNESS_MOVE_NOT_PERMITTED,
        "only the session's owner may move it",
        None,
    )
}

fn unsupported(harness: &str) -> Refusal {
    Refusal::new(
        errors::HARNESS_MOVE_UNSUPPORTED,
        &format!("this runner doesn't move {harness} this way"),
        Some(json!({"harness": harness})),
    )
}

/// Whether the messages of a chat on `harness` travel in a package even when the chat only
/// changes to another harness of this runner. For the other harnesses the import reads the
/// messages from the harness itself.
fn leaves_in_package(harness: &str) -> bool {
    matches!(harness, ANTIGRAVITY | PI)
}

pub(super) fn package_invalid(reason: &str) -> Refusal {
    Refusal::new(
        errors::HARNESS_MOVE_PACKAGE_INVALID,
        "the package isn't the one that the source exported",
        Some(json!({"reason": reason})),
    )
}

/// `refused` as an import may answer it. The translation has codes of its own for a chat that
/// can't be written for the destination. A coordinator knows only the contract's codes: after an
/// unknown one it can't tell whether the import is over, and doesn't let the old chat go on.
fn named_by_contract(refused: Refusal) -> Refusal {
    const OWN: &[&str] = &[
        "harness_move_added_entry_without_source",
        "harness_move_destination_not_fresh",
        "harness_move_newer_message",
        "harness_move_newest_has_tools",
        "harness_move_newest_not_standalone",
        "harness_move_not_supported",
        "harness_move_plan_mismatch",
    ];
    if !OWN.contains(&refused.code.as_ref()) {
        return refused;
    }
    let reason = refused.code.trim_start_matches("harness_move_");
    Refusal::new(
        errors::HARNESS_MOVE_PACKAGE_INVALID,
        &refused.message,
        Some(json!({"reason": reason})),
    )
}

fn package_gone() -> Refusal {
    Refusal::new(
        errors::HARNESS_MOVE_PACKAGE_GONE,
        "the package was released, or its move was aborted",
        None,
    )
}

pub(super) fn started() -> Refusal {
    Refusal::new(
        errors::HARNESS_MOVE_STARTED,
        "the new session has started; the move can only go forward",
        None,
    )
}

fn not_frozen() -> Refusal {
    Refusal::new(
        errors::HARNESS_MOVE_NOT_FROZEN,
        "freeze the session until it is idle first",
        None,
    )
}

fn required() -> Refusal {
    refusal(
        SealedHistoryRefusal::sealed_history_required(),
        "this chat depends on its sealed history, so it can only move with it",
    )
}

fn cannot_seal(reason: &str) -> Refusal {
    refusal(
        SealedHistoryRefusal::sealed_history_unavailable(reason),
        "the chat's closed messages can't be sealed, and it can't move without them",
    )
}

const NOT_ENOUGH_SPACE: &str = "not_enough_space";

fn not_enough_space(free: u64) -> Refusal {
    let needed = crate::runner::closed::files::MOVE_SPACE_FLOOR;
    let mut refused = refusal(
        SealedHistoryRefusal::sealed_history_unavailable(NOT_ENOUGH_SPACE),
        &format!(
            "the disk has {} MiB free, and moving this chat needs {} MiB",
            free >> 20,
            needed >> 20
        ),
    );
    if let Some(detail) = &mut refused.detail {
        detail["free_bytes"] = json!(free);
        detail["needed_bytes"] = json!(needed);
    }
    refused
}

/// Decode one strict request. The refusal names the member when serde does.
pub(super) fn strict<T: DeserializeOwned>(params: Value) -> Result<T, Refusal> {
    serde_json::from_value(params).map_err(|error| {
        let text = error.to_string();
        Refusal::invalid(text.split('`').nth(1).unwrap_or("params"))
    })
}

fn length(field: &str, value: &str, most: usize) -> Result<(), Refusal> {
    if (1..=most).contains(&value.chars().count()) {
        Ok(())
    } else {
        Err(Refusal::invalid(field))
    }
}

/// One request under its key, as its answer is kept.
pub(super) struct Asked {
    route: String,
    key: String,
    request: String,
}

impl Asked {
    fn new(
        route: &str,
        method: &str,
        key: &str,
        request: &impl Serialize,
    ) -> Result<Self, Refusal> {
        length("request_key", key, 256)?;
        Ok(Self {
            route: route.to_owned(),
            key: key.to_owned(),
            request: serde_json::to_string(&(method, request)).map_err(unavailable)?,
        })
    }

    /// Keep `answer`, unless one was kept before.
    pub(super) fn answered(
        &self,
        conn: &rusqlite::Connection,
        answer: &Value,
        now: u64,
    ) -> rusqlite::Result<()> {
        sealed_moves::put_reply(
            conn,
            &self.route,
            &self.key,
            &self.request,
            &json!({ "result": answer }),
            now,
        )
    }
}

/// Whether `refusal` ends its call: the same request is refused the same way again. Codes
/// outside the contract name a state that passes, such as a host that isn't running.
fn ends_call(refusal: &Refusal) -> bool {
    const FINAL: &[&str] = &[
        errors::HARNESS_MOVE_PACKAGE_INVALID,
        errors::HARNESS_MOVE_SOURCE_ADVANCED,
        errors::SEALED_PART_UNREADABLE,
        errors::SEALED_HISTORY_REQUIRED,
        errors::SEALED_HISTORY_UNAVAILABLE,
        errors::MESSAGE_ID_REPEATED,
        errors::HARNESS_MOVE_NUMBERING_DIFFERS,
    ];
    FINAL.contains(&refusal.code.as_ref())
        // Freeing space can make the very same freeze request succeed.
        && !(refusal.code == errors::SEALED_HISTORY_UNAVAILABLE
            && refusal.detail.as_ref().and_then(|detail| detail["reason"].as_str())
                == Some(NOT_ENOUGH_SPACE))
        && !errors::is_retryable_with_detail(&refusal.code, refusal.detail.as_ref())
}

/// The new form of `freeze` and `abort`, told apart by its `move_id`. `None` for the old one.
pub(super) async fn with_move_id(
    runner: &Runner,
    binding: &Binding,
    method: &str,
    params: &Value,
) -> Option<Result<Value, Refusal>> {
    if !runner.serves_sealed_history() || params.get("move_id").is_none() {
        return None;
    }
    let params = params.clone();
    Some(match method {
        FREEZE => runner.freeze_for_move(binding, params).await,
        ABORT => runner.abort_move(binding, params).await,
        _ => return None,
    })
}

/// Serve one of the [`NEW`] calls.
pub async fn serve(
    runner: &Runner,
    operation: &'static str,
    principal: Option<&Principal>,
    binding: Option<&Binding>,
    body: &[u8],
) -> Result<Value, Refusal> {
    let super::Body { params, .. } = serde_json::from_slice(body).map_err(invalid)?;
    match operation {
        ops::HARNESS_MOVE_PACKAGE_PAGE | ops::HARNESS_MOVE_MEDIA_PAGE => {
            let caller = principal.ok_or_else(not_permitted)?;
            return runner.package_page(operation, caller, params).await;
        }
        first_view::METHOD => return runner.install_first_view(principal, binding, params).await,
        _ => {}
    }
    let caller = principal
        .filter(|caller| crate::module_identity::is_prefrontal(caller))
        .ok_or_else(not_permitted)?;
    match operation {
        ops::SEALED_HISTORY_RELEASE_PART => return runner.release_part(caller, params).await,
        ops::HARNESS_MOVE_RELEASE_PACKAGE => return runner.release_package(caller, params),
        _ => {}
    }
    let binding = admit_session_route(binding)?;
    runner.check_held_elsewhere(&binding.session_ref()?, operation)?;
    match operation {
        ops::HARNESS_MOVE_EXPORT => runner.export_move(binding, params).await,
        ops::HARNESS_MOVE_IMPORT => runner.import_move(binding, params).await,
        ops::SEALED_HISTORY_LEAVE => runner.leave_move(binding, params).await,
        _ => Err(invalid("unknown harness_move method")),
    }
}

/// A coordinator ends a switch rather than wait longer than this for a run.
const LONGEST_WAIT_MS: u64 = 15 * 60 * 1000;

/// Whether a paused run would hold up a switch: only a person can let it go on, which here
/// is a spending limit, or its wait is known to last long. Any other paused run, one waiting
/// for a free account or for its restart, goes on by itself while the chat is held.
fn holds_up(waits: &RunAwaits, now_ms: u64) -> bool {
    waits.reason == Some(RunReason::from(SPEND_LIMIT.to_owned()))
        || waits
            .next_ms
            .is_some_and(|next| next > now_ms.saturating_add(LONGEST_WAIT_MS))
}

impl Runner {
    /// Whether the deployment keeps sealed history, and with it the move calls that use it.
    pub fn serves_sealed_history(&self) -> bool {
        self.closed_files().is_some()
    }

    /// The answer kept under the key of `asked`, if there is one.
    pub(super) fn replay(&self, asked: &Asked) -> Result<Option<Value>, Refusal> {
        let kept = self.store.read("", |tx| {
            sealed_moves::reply(tx.tx, &asked.route, &asked.key)
        })?;
        let Some((request, mut kept)) = kept else {
            return Ok(None);
        };
        if request != asked.request {
            return Err(Refusal::new(
                errors::HARNESS_MOVE_KEY_REUSED,
                "request_key was used for another request",
                None,
            ));
        }
        match kept.get_mut("refusal").map(Value::take) {
            Some(refused) => Err(serde_json::from_value(refused).map_err(unavailable)?),
            None => Ok(Some(kept["result"].take())),
        }
    }

    /// Keep the outcome of a call that is over, and answer it.
    pub(super) fn conclude(
        &self,
        asked: &Asked,
        outcome: Result<Value, Refusal>,
    ) -> Result<Value, Refusal> {
        let kept = match &outcome {
            Ok(answer) => json!({ "result": answer }),
            Err(refused) if ends_call(refused) => json!({ "refusal": refused }),
            Err(_) => return outcome,
        };
        let now = self.now();
        self.store
            .cuts
            .db
            .with_conn_fenced(|tx| {
                sealed_moves::put_reply(tx, &asked.route, &asked.key, &asked.request, &kept, now)
            })
            .map_err(unavailable)?;
        outcome
    }

    /// The agent's chat at `reference`, which only its owner may move.
    pub(super) fn movable(
        &self,
        caller: &Binding,
        reference: &str,
    ) -> Result<SessionRecord, Refusal> {
        let session = self
            .session(reference)?
            .filter(crate::agent_streams::is_agent_head)
            .ok_or_else(|| {
                Refusal::new(
                    "session_not_found",
                    "the runner does not hold this agent head",
                    None,
                )
            })?;
        if !session.owner.admits(caller) {
            return Err(not_permitted());
        }
        Ok(session)
    }

    /// Whether the chat needs its sealed parts: it changed its harness with them, so that its
    /// older messages are nowhere else.
    pub(in crate::runner) fn depends_on_sealed(&self, reference: &str) -> Result<bool, Refusal> {
        Ok(self.store.read(reference, |tx| {
            // A move that left nothing behind gave no parts, and the chat is still whole here.
            let given = tx
                .closed_session()?
                .is_some_and(|closed| !closed.given.is_empty());
            Ok(given || tx.border()?.is_some())
        })?)
    }

    async fn freeze_for_move(&self, binding: &Binding, params: Value) -> Result<Value, Refusal> {
        let request: FreezeRequest = strict(params)?;
        length("move_id", &request.move_id, 128)?;
        let reference = binding.session_ref()?;
        self.check_left(&reference, FREEZE)?;
        let asked = Asked::new(&reference, FREEZE, &request.request_key, &request)?;
        if let Some(answer) = self.replay(&asked)? {
            return Ok(answer);
        }
        let outcome = self
            .freeze_move(binding, &reference, &request, &asked)
            .await;
        match &outcome {
            // The coordinator asks again under the same key until the session is idle.
            Ok(answer) if !answer.idle => {}
            _ => {
                return self.conclude(
                    &asked,
                    outcome.and_then(|answer| serde_json::to_value(answer).map_err(unavailable)),
                )
            }
        }
        serde_json::to_value(outcome?).map_err(unavailable)
    }

    /// Do what waits for the session's next model request, which a chat about to switch may
    /// never send: the compaction provider's Setup in this process, and the view that it has
    /// handed over, since the switch is to leave behind what the view has summarized. A turn
    /// that is going does both at its own next request.
    async fn catch_up_with_provider(
        &self,
        reference: &str,
        session: &SessionRecord,
        move_id: &str,
    ) -> Result<(), Refusal> {
        let Some(compaction) = self.compaction() else {
            return Ok(());
        };
        let busy = || {
            self.store.read(reference, |tx| {
                // This move's own hold doesn't make the chat busy; another move's does.
                let held = sealed_moves::at_source(tx.tx, reference)?
                    .filter(|found| found.move_id == move_id);
                let cut = held.as_ref().map(|found| found.cut.as_str());
                self.freeze_blocker(tx.tx, reference, cut, Waiting::MayStay)
            })
        };
        let waits = || {
            let views = compaction.sessions.views(reference);
            Ok::<_, Refusal>(views.map_err(unavailable)?.pending.is_some())
        };
        let unread = !compaction.sessions.set_up_here(reference)
            && self.store.cuts.gate.check(reference).is_ok();
        if !(unread || waits()?) || busy()?.is_some() {
            return Ok(());
        }
        // Before the switch, the provider compares its own message ids with those of the move's
        // list. It can still hold ids that an earlier version gave to answers with the same
        // words, until a Setup makes it read the messages again.
        if unread {
            if let Err(refusal) = self.compaction_notice_pass(reference, true).await {
                tracing::warn!(target: "harness_move", session = reference, code = %refusal.code,
                    "the compaction provider couldn't read a chat about to switch again");
            }
            if !waits()? {
                return Ok(());
            }
        }
        let Some(facts) = self.compaction_facts(session).await? else {
            return Ok(());
        };
        let (_, entries, window) = self.compaction_transcript(reference, session).await?;
        let applied = compaction
            .sessions
            .apply_accepted(reference, &facts, &entries, window.as_ref())
            .await
            .map_err(unavailable)?;
        tracing::info!(target: "harness_move", session = reference, applied,
            "a chat about to switch took the view that waited for its next request");
        Ok(())
    }

    async fn freeze_move(
        &self,
        binding: &Binding,
        reference: &str,
        request: &FreezeRequest,
        asked: &Asked,
    ) -> Result<FreezeAnswer, Refusal> {
        self.move_root()?;
        let session = self.movable(binding, reference)?;
        let packaged = leaves_in_package(&session.harness);
        let known = match session.harness.as_str() {
            OPENCODE2 | CLAUDE_CODE => true,
            _ => packaged && request.sealed.is_some(),
        };
        if !known {
            return Err(unsupported(&session.harness));
        }
        let depends = self.depends_on_sealed(reference)?;
        match &request.sealed {
            None if depends => return Err(required()),
            None => {}
            Some(sealed) => {
                // It can be another runner's harness. The export then names its reader.
                let to = &sealed.to.harness;
                if !valid_harness_name(to) || *to == session.harness {
                    return Err(unsupported(to));
                }
            }
        }
        // Also while the move holds the session: the summary may be made after a first freeze.
        if request.sealed.is_some() {
            self.catch_up_with_provider(reference, &session, &request.move_id)
                .await?;
        }
        if !self.held_by_move(reference, &request.move_id)? && request.sealed.is_some() {
            match self.sealed_for_move(reference).await? {
                ForMove::Behind { done, total } => {
                    let mut answer = FreezeAnswer::new(false, self.queued(reference, &session)?);
                    answer.sealing = Some(SealingProgress::new(done, total));
                    return Ok(answer);
                }
                ForMove::LowSpace { free } => return Err(not_enough_space(free)),
                ForMove::Unable(_) if !depends => self.check_copy_space()?,
                _ => {}
            }
        }
        let blocker = self
            .hold_harness_source(
                reference,
                binding,
                Waiting::MayStay,
                packaged,
                |tx, cut, new| {
                    if new {
                        sealed_moves::begin(tx, cut, &request.move_id, reference)
                    } else {
                        Ok(())
                    }
                },
            )
            .await?;
        // Another move can have taken the hold since it was looked at.
        if !self.held_by_move(reference, &request.move_id)? {
            return Err(moving());
        }
        if blocker.is_some() {
            return self.not_idle(reference, &session);
        }
        let sealed = match &request.sealed {
            None => None,
            Some(sealed) => match self.sealed_for_move(reference).await? {
                // The last turn moved the border on.
                ForMove::Behind { .. } => return self.not_idle(reference, &session),
                ForMove::LowSpace { free } => return Err(not_enough_space(free)),
                ForMove::Unable(reason) if depends => return Err(cannot_seal(reason)),
                ForMove::Unable(_) => {
                    self.check_copy_space()?;
                    None
                }
                ForMove::Nothing => Some((Vec::new(), sealed.input_limit)),
                ForMove::Sealed(border) => {
                    Some((self.parts_through(reference, &border)?, sealed.input_limit))
                }
            },
        };
        let sealed = match sealed {
            None => None,
            Some((parts, limit)) => {
                let size = self.last_request_size(reference).await?;
                let fits = size.zip(limit).is_some_and(|(size, limit)| size <= limit);
                let mut answer = FreezeSealedAnswer::new(parts, fits);
                if let Some(tokens) = size {
                    answer = answer.with_size(tokens);
                }
                let formats = self.sealed_formats(reference).await.ok_or_else(|| {
                    Refusal::transient("the chat's sealed messages can't be read right now")
                })?;
                Some(answer.with_formats(formats))
            }
        };
        let mut answer = FreezeAnswer::new(true, 0);
        answer.through = self.newest(reference).await?;
        answer.sealed.clone_from(&sealed);
        let frozen = Frozen {
            through: answer.through.clone(),
            sealed,
            exported_to: None,
        };
        let now = self.now();
        let mut outdated = None;
        // A message that rides on a turn is chosen for it under this lock, so none is on its
        // way to the harness while the answer is given.
        let _guard = self.lock(reference).await;
        let idle = self
            .store
            .cuts
            .db
            .with_conn_fenced(|tx| {
                let Some(found) = sealed_moves::at_source(tx, reference)?
                    .filter(|found| found.move_id == request.move_id)
                else {
                    return Ok(None);
                };
                let cut = Some(found.cut.as_str());
                if self
                    .freeze_blocker(tx, reference, cut, Waiting::MayStay)?
                    .is_some()
                {
                    return Ok(Some(false));
                }
                answer.queued = queued_in(&self.store.reading(tx, reference), &session)?;
                sealed_moves::set_frozen(tx, &found.cut, &frozen)?;
                // It was written for the answer before this one, whose border can lie earlier.
                if sealed_moves::delete_package_of(tx, &found.cut)? {
                    outdated = Some(found.cut);
                }
                asked.answered(tx, &json!(answer), now)?;
                Ok(Some(true))
            })
            .map_err(unavailable)?;
        if let Some(cut) = outdated {
            self.remove_package_files(&cut)?;
        }
        match idle {
            Some(true) => Ok(answer),
            Some(false) => self.not_idle(reference, &session),
            None => Err(moving()),
        }
    }

    fn check_copy_space(&self) -> Result<(), Refusal> {
        if let Some(files) = self.closed_files() {
            if let Some(free) = files.lacks_space(true).map_err(unavailable)? {
                return Err(not_enough_space(free));
            }
        }
        Ok(())
    }

    fn not_idle(&self, reference: &str, session: &SessionRecord) -> Result<FreezeAnswer, Refusal> {
        let mut answer = FreezeAnswer::new(false, self.queued(reference, session)?);
        answer.paused = self.paused(reference, session)?;
        Ok(answer)
    }

    /// Whether move `move_id` holds the session. Refused when something else does.
    fn held_by_move(&self, reference: &str, move_id: &str) -> Result<bool, Refusal> {
        let (hold, found) = self.store.read(reference, |tx| {
            Ok((
                state::hold_at_source(tx.tx, reference)?,
                sealed_moves::at_source(tx.tx, reference)?,
            ))
        })?;
        if let Some(cut) = hold {
            return match found {
                Some(found) if found.cut == cut && found.move_id == move_id => Ok(true),
                _ => Err(moving()),
            };
        }
        use crate::agent_data::freeze::Frozen as Gate;
        match self.store.cuts.gate.check_intake(reference) {
            Ok(()) => Ok(false),
            Err(Gate::Moving(cut)) => {
                let ours = self
                    .store
                    .read(reference, |tx| state::owns_cut(tx.tx, &cut))?;
                Err(if ours {
                    moving()
                } else {
                    Refusal::new(
                        errors::HARNESS_MOVE_CONFLICT,
                        "the chat is being moved to another computer or archived",
                        None,
                    )
                })
            }
            Err(closed) => Err(closed.into()),
        }
    }

    fn queued(&self, reference: &str, session: &SessionRecord) -> Result<u64, Refusal> {
        Ok(self
            .store
            .snapshot(reference, |tx| queued_in(tx, session))?)
    }

    /// Why the open run waits, when the coordinator shouldn't wait for it ([`holds_up`]).
    fn paused(&self, reference: &str, session: &SessionRecord) -> Result<Option<String>, Refusal> {
        let runs = self
            .store
            .snapshot(reference, |tx| tx.live_runs_on::<RunMeta>(&session.lineage))?;
        let now = self.now();
        Ok(runs.iter().rev().find_map(|run| {
            if run.plan_pause().is_some() {
                return Some("account_limit".to_owned());
            }
            let waits = run.pause_wait().or_else(|| {
                let (paused, waits) = self.run_wait(reference, &run.run_id);
                waits.filter(|_| paused)
            })?;
            let reason = serde_json::to_value(waits.reason.as_ref()?).ok()?;
            holds_up(&waits, now).then(|| reason.as_str().unwrap_or("paused").to_owned())
        }))
    }

    /// The newest message, with the number `session.entries` gives it.
    async fn newest(&self, reference: &str) -> Result<Option<FreezeThrough>, Refusal> {
        let history = self.closed_history(reference).await?;
        let last = history.last();
        Ok(history
            .mids(self, last, last)?
            .and_then(|mids| mids.into_iter().next())
            .map(|mid| FreezeThrough::new(mid, last)))
    }

    /// The chat's sealed parts up to `border`, as every runner names them.
    fn parts_through(
        &self,
        reference: &str,
        border: &super::Border,
    ) -> Result<Vec<SealedPart>, Refusal> {
        let broken = || cannot_seal(errors::sealed_part_reasons::DAMAGED);
        let given = self
            .store
            .read(reference, |tx| tx.closed_session())?
            .map(|closed| closed.given)
            .unwrap_or_default();
        let parts = self.closed_parts(reference, border)?;
        if parts.last().map(|part| &part.through) != Some(border) {
            return Err(broken());
        }
        // The coordinator refuses a list that doesn't start with the one it saved. Say it here
        // first, while the chat can still go on where it is.
        if !given.is_empty() {
            check_successor(&given, &parts).map_err(|_| broken())?;
        }
        Ok(parts)
    }

    /// Only the last request under the current view can tell the coordinator
    /// how much input the chat used. Never substitute an older measurement.
    async fn last_request_size(&self, reference: &str) -> Result<Option<u64>, Refusal> {
        let Some(compaction) = self.compaction() else {
            return Ok(None);
        };
        if !compaction
            .sessions
            .last_request_under_applied(reference)
            .map_err(unavailable)?
        {
            return Ok(None);
        }
        let history = self.closed_history(reference).await?;
        let last = history.last();
        for back in 0..REPLIES_BACK.min(last) {
            let page = self
                .closed_page(&history, last - back, 1, usize::MAX, None)
                .await?;
            let Some(message) = page.messages.first() else {
                break;
            };
            if message.entry.role != Role::Assistant {
                continue;
            }
            let size = message
                .entry
                .usage
                .as_ref()
                .and_then(|usage| usage.prompt_tokens);
            return Ok(size);
        }
        Ok(None)
    }

    async fn export_move(&self, binding: &Binding, params: Value) -> Result<Value, Refusal> {
        const METHOD: &str = ops::HARNESS_MOVE_EXPORT;
        let request: ExportRequest = strict(params)?;
        length("move_id", &request.move_id, 128)?;
        let reference = binding.session_ref()?;
        self.check_left(&reference, METHOD)?;
        let asked = Asked::new(&reference, METHOD, &request.request_key, &request)?;
        // Writing a long chat can outlast its caller's patience. A repeat waits here for the first
        // call's answer: a second package would replace the file that this answer names.
        let _export = self.store.cuts.lock(&format!("export:{reference}")).await;
        if let Some(answer) = self.replay(&asked)? {
            return Ok(answer);
        }
        let outcome = self
            .write_package(binding, &reference, &request)
            .await
            .and_then(|answer| serde_json::to_value(answer).map_err(unavailable));
        self.conclude(&asked, outcome)
    }

    async fn write_package(
        &self,
        binding: &Binding,
        reference: &str,
        request: &ExportRequest,
    ) -> Result<ExportAnswer, Refusal> {
        let session = self.movable(binding, reference)?;
        if !request.sealed && self.depends_on_sealed(reference)? {
            return Err(required());
        }
        // This runner's own import reads the source itself, and only from a border on.
        if !request.sealed && request.reader == MODULE_ID {
            return Err(unsupported(&session.harness));
        }
        let _source = self.send_gate(reference).await;
        let (found, busy) = self.store.read(reference, |tx| {
            let found = sealed_moves::at_source(tx.tx, reference)?
                .filter(|found| found.move_id == request.move_id);
            let busy = match &found {
                Some(found) => self
                    .freeze_blocker(tx.tx, reference, Some(&found.cut), Waiting::MayStay)?
                    .is_some(),
                None => true,
            };
            Ok((found, busy))
        })?;
        let (Some(found), false) = (found, busy) else {
            return Err(not_frozen());
        };
        let mut frozen = found.frozen.ok_or_else(not_frozen)?;
        let newest = self.newest(reference).await?;
        let Some(through) = newest
            .clone()
            .filter(|through| through.mid == request.through_mid && newest == frozen.through)
        else {
            return Err(source_advanced(newest.as_ref()));
        };
        let sealed = match &frozen.sealed {
            _ if !request.sealed => None,
            Some(sealed) => Some(SealedParts::new(sealed.parts.clone())),
            None => return Err(cannot_seal(errors::sealed_part_reasons::UNSUPPORTED)),
        };
        let model = self
            .request_route(reference, &session)?
            .model
            .ok_or_else(|| unavailable("the session has no model"))?;
        let model = Model::new(model.provider, model.model);
        let now = self.now();
        let told = match &sealed {
            Some(sealed) => {
                let border = border::after_parts(&sealed.parts);
                let told = self.told_list(reference, &session, &border, request);
                Some(told.await?)
            }
            None => None,
        };
        let written = match sealed {
            // A chat without a part goes whole into the package, whoever reads it.
            Some(sealed)
                if request.reader == MODULE_ID
                    && !leaves_in_package(&session.harness)
                    && !sealed.parts.is_empty() =>
            {
                let source = Source::new(
                    MODULE_ID.into(),
                    session.harness.clone(),
                    reference.to_owned(),
                    model,
                )
                .with_session(&session.session);
                self.write_header(&found.cut, source, sealed, told.clone(), now)?
            }
            sealed => {
                let border = sealed
                    .as_ref()
                    .and_then(|sealed| sealed.parts.last())
                    .map(|part| part.through.clone());
                let facts = package::HeaderFacts {
                    runner_module: MODULE_ID.into(),
                    model,
                    through: Through::new(through.mid, through.source_entry),
                    sealed,
                    list: told.clone(),
                    summary: None,
                    created_at_ms: i64::try_from(now).unwrap_or(i64::MAX),
                };
                let folder = self.package_folder(&found.cut)?;
                package::write(self, reference, border.as_ref(), facts, &folder).await?
            }
        };
        let view_now = self.told_compaction(reference, &session)?;
        // The header says which view applied while the messages were read. A view that changed
        // meanwhile could name others.
        if told.is_some_and(|told| told.compaction != view_now) {
            self.remove_package_files(&found.cut)?;
            return Err(Refusal::transient(
                "the chat's view changed while the package was written",
            ));
        }
        let media = (written.media.count, written.media.bytes);
        let package = Package {
            id: written.package_id.clone(),
            cut: found.cut,
            reader: request.reader.clone(),
            bytes: written.bytes,
            sha256: written.sha256.clone(),
            entries: written.entries,
            media,
            created_at: now,
        };
        frozen.exported_to = Some(request.reader.clone()).filter(|reader| reader != MODULE_ID);
        self.store
            .cuts
            .db
            .with_conn_fenced(|tx| {
                sealed_moves::set_frozen(tx, &package.cut, &frozen)?;
                sealed_moves::put_package(tx, &package)
            })
            .map_err(unavailable)?;
        Ok(ExportAnswer::new(
            written.package_id,
            written.bytes,
            written.sha256,
            written.entries,
            ExportMedia::new(media.0, media.1),
        ))
    }

    /// Write the package of a move whose messages the import reads from the harness itself: a
    /// header without entries.
    fn write_header(
        &self,
        cut: &str,
        source: Source,
        sealed: SealedParts,
        told: Option<package::ListTold>,
        now: u64,
    ) -> Result<package::Written, Refusal> {
        let id = format!("pkg_{}", uuid::Uuid::new_v4().simple());
        let border = &sealed.parts.last().ok_or_else(not_frozen)?.through;
        // The destination reads the messages in use from the source itself, so the package has
        // none and ends at the border.
        let mut header = Header::new(
            id.clone(),
            source,
            Through::new(border.mid.clone(), border.ordinal),
            0,
            MediaTotals::new(0, 0),
            i64::try_from(now).unwrap_or(i64::MAX),
        )
        .with_sealed(sealed);
        package::tell(&mut header, told);
        let bytes = Encoder::new(Vec::new(), header)
            .and_then(Encoder::finish)
            .map_err(unavailable)?;
        let sha256 = cortexkit_role_llm_runner::content_digest::sha256_hex(&bytes);
        let folder = self.package_folder(cut)?;
        package::remove(&folder)?;
        files::write_bytes(&folder.join(PACKAGE_FILE), &bytes)?;
        Ok(package::Written {
            package_id: id,
            bytes: bytes.len() as u64,
            sha256,
            entries: 0,
            media: MediaTotals::new(0, 0),
        })
    }

    /// What a package after `border` says for the move list: the numbers go on from the same
    /// floor as those of a move between this runner's own harnesses.
    async fn told_list(
        &self,
        reference: &str,
        session: &SessionRecord,
        border: &super::Border,
        request: &ExportRequest,
    ) -> Result<package::ListTold, Refusal> {
        let told = package::ListTold {
            tag_floor: self.move_floor(reference, session, Some(border))?,
            compaction: self.told_compaction(reference, session)?,
        };
        let cuts = told
            .compaction
            .as_ref()
            .is_some_and(|item| item.view.is_some());
        // This runner's own import makes the same check. Another one can't: it doesn't know
        // where the messages that it wasn't given stand.
        if cuts && request.reader != MODULE_ID {
            let head = self
                .store
                .snapshot(reference, |tx| super::Head::read_source(tx, None))??;
            self.check_border(reference, &head, border).await?;
        }
        Ok(told)
    }

    /// The chat's compaction provider, its preset and the view that applies now. One that waits
    /// isn't told: no request went out under it.
    fn told_compaction(
        &self,
        reference: &str,
        session: &SessionRecord,
    ) -> Result<Option<Compaction>, Refusal> {
        let (Some(item), Some(compaction)) = (&session.compaction, self.compaction()) else {
            return Ok(None);
        };
        let views = compaction.sessions.views(reference).map_err(unavailable)?;
        let told = Compaction::new(&item.provider, &item.preset);
        Ok(Some(match &views.applied {
            Some(view) => told.with_view(serde_json::to_value(view).map_err(unavailable)?),
            None => told,
        }))
    }

    /// Where the package of the move that `cut` holds is.
    fn package_folder(&self, cut: &str) -> Result<PathBuf, Refusal> {
        Ok(self
            .move_root()?
            .join("harness-moves")
            .join(cut)
            .join(PACKAGE_FOLDER))
    }

    pub(super) fn remove_package_files(&self, cut: &str) -> Result<(), Refusal> {
        let folder = self.package_folder(cut)?;
        package::remove(&folder)?;
        // Both folders go when nothing else is in them.
        let _ = std::fs::remove_dir(&folder);
        if let Some(parent) = folder.parent() {
            let _ = std::fs::remove_dir(parent);
        }
        Ok(())
    }

    /// `harness_move.package_page` and `harness_move.media_page`. The package holds the whole
    /// chat, so only the runner it was exported for and the chat's owner read it.
    async fn package_page(
        &self,
        operation: &'static str,
        caller: &Principal,
        params: Value,
    ) -> Result<Value, Refusal> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Request {
            package_id: String,
            #[serde(default)]
            media_ref: Option<String>,
            offset: u64,
            limit: u64,
        }
        let request: Request = strict(params)?;
        if request.media_ref.is_some() != (operation == ops::HARNESS_MOVE_MEDIA_PAGE) {
            return Err(Refusal::invalid("media_ref"));
        }
        let (package, owned) = self.package_for(caller, &request.package_id)?;
        let package = package.ok_or_else(package_gone);
        let reads = |package: &Package| matches!(caller, Principal::Reserved { module_id } if *module_id == package.reader);
        match &package {
            Ok(package) if owned || reads(package) => {}
            // A package that is gone has no reader any more; its id says nothing about the chat.
            Err(_) => {}
            Ok(_) => return Err(not_permitted()),
        }
        let package = package?;
        if self.is_expired(&package) {
            return Err(package_gone());
        }
        let folder = self.package_folder(&package.cut)?;
        let media_ref = request.media_ref.clone();
        let page = tokio::task::spawn_blocking(move || match media_ref {
            Some(media_ref) => {
                package::media_page(&folder, &media_ref, request.offset, request.limit)
            }
            None => package::page(&folder, request.offset, request.limit),
        })
        .await
        .map_err(unavailable)??;
        let mut answer = json!({
            "package_id": package.id,
            "offset": page.offset,
            "data_base64": STANDARD.encode(&page.data),
            "sha256": page.sha256,
            "next_offset": page.next_offset,
        });
        if let Some(media_ref) = request.media_ref {
            answer["media_ref"] = json!(media_ref);
        }
        Ok(answer)
    }

    fn is_expired(&self, package: &Package) -> bool {
        self.now().saturating_sub(package.created_at) >= PACKAGE_KEPT.as_millis() as u64
    }

    /// The package `id`, and whether `caller` owns the chat it holds. A package without a
    /// chat belongs to nobody any more.
    fn package_for(
        &self,
        caller: &Principal,
        id: &str,
    ) -> Result<(Option<Package>, bool), Refusal> {
        Ok(self.store.read("", |tx| {
            let package = sealed_moves::package(tx.tx, id)?;
            let found = match &package {
                Some(package) => sealed_moves::by_cut(tx.tx, &package.cut)?,
                None => None,
            };
            let owned = match found {
                Some(found) => self
                    .store
                    .reading(tx.tx, &found.source)
                    .session::<SessionRecord>()?
                    .is_none_or(|source| {
                        crate::module_identity::same_principal(caller, &source.owner.principal)
                    }),
                None => true,
            };
            Ok((package, owned))
        })?)
    }

    /// Delete the packages that nobody released in a day.
    pub(super) fn expire_packages(&self) {
        if !self.serves_sealed_history() {
            return;
        }
        let until = self.now().saturating_sub(PACKAGE_KEPT.as_millis() as u64);
        let expired = self
            .store
            .read("", |tx| sealed_moves::packages_until(tx.tx, until))
            .unwrap_or_default();
        for package in expired {
            if let Err(refused) = self.drop_package(&package) {
                tracing::warn!(reason = %refused.message, "could not delete an old move package");
            }
        }
    }

    fn drop_package(&self, package: &Package) -> Result<(), Refusal> {
        self.remove_package_files(&package.cut)?;
        self.store
            .cuts
            .db
            .with_conn_fenced(|tx| sealed_moves::delete_package(tx, &package.id))
            .map_err(unavailable)
    }

    fn release_package(&self, caller: &Principal, params: Value) -> Result<Value, Refusal> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Request {
            package_id: String,
        }
        let request: Request = strict(params)?;
        let (package, owned) = self.package_for(caller, &request.package_id)?;
        if !owned {
            return Err(not_permitted());
        }
        if let Some(package) = package {
            self.drop_package(&package)?;
        }
        Ok(json!({}))
    }

    async fn import_move(&self, binding: &Binding, params: Value) -> Result<Value, Refusal> {
        const METHOD: &str = ops::HARNESS_MOVE_IMPORT;
        let request: ImportRequest = strict(params)?;
        length("move_id", &request.move_id, 128)?;
        let route = binding.session_ref()?;
        let asked = Asked::new(&route, METHOD, &request.request_key, &request)?;
        if let Some(answer) = self.replay(&asked)? {
            return Ok(answer);
        }
        let outcome = self
            .stage_import(binding, &request)
            .await
            .map_err(named_by_contract)
            .and_then(|answer| serde_json::to_value(answer).map_err(unavailable));
        self.conclude(&asked, outcome)
    }

    async fn stage_import(
        &self,
        binding: &Binding,
        request: &ImportRequest,
    ) -> Result<ImportReply, Refusal> {
        let direction = Direction::for_target(&request.to).map_err(|_| unsupported(&request.to))?;
        if binding.harness() != direction.target() {
            return Err(Refusal::invalid("to"));
        }
        let name = &binding.identity.session;
        // The route is the new session's, and the request says so too. The harness's own id
        // for the session is another one.
        if request.session_name.as_ref() != Some(name)
            || !crate::moved_view::valid_session_name(name)
        {
            return Err(Refusal::invalid("session_name"));
        }
        // A whole chat without sealed parts isn't imported yet, from no runner.
        let Some(sealed) = &request.sealed else {
            return Err(unsupported(&request.to));
        };
        if request.package.runner_module != MODULE_ID {
            return staged_list(self.import_elsewhere(binding, request, sealed).await?);
        }
        let (source, package, found, frozen) = self.exported(binding, request)?;
        let exported = frozen.sealed.ok_or_else(package_gone)?.parts;
        if sealed.parts != exported || check_parts(&sealed.parts).is_err() {
            return Err(package_invalid("sealed_mismatch"));
        }
        self.open_parts(&sealed.parts).await?;
        let newest = self.newest(&found.source).await?;
        let Some(through) = newest.clone().filter(|_| newest == frozen.through) else {
            return Err(source_advanced(newest.as_ref()));
        };
        // For most harnesses the package only says where the move starts, and the messages are
        // read from the harness, also when the package has them.
        let folder = self.package_folder(&package.cut)?;
        let file = folder.join(PACKAGE_FILE);
        let header = private_fs::open_regular(&file).map_err(unavailable)?;
        let header = Decoder::new(BufReader::new(header)).map_err(source::broken)?;
        let list = source::ListFacts::of(header.header())?;
        let entries = leaves_in_package(&source.harness).then(|| source::Package {
            cut: 0,
            file,
            folder,
            sha256: package.sha256,
            id: package.id,
            session_ref: found.source.clone(),
            through: through.clone(),
            parts: exported,
        });
        let staged = self
            .translate_from(
                Translate {
                    session_ref: found.source,
                    to: request.to.clone(),
                    model: super::move_in::Model {
                        provider: request.model.provider.clone(),
                        model: request.model.model.clone(),
                    },
                    session_name: Some(name.clone()),
                    through_mid: Some(through.mid),
                    dry_run: false,
                    border: Some(border::after_parts(&sealed.parts)),
                },
                true,
                Some(&super::Import {
                    list,
                    package: entries,
                }),
            )
            .await?;
        staged_list(staged)
    }

    /// The move whose package `request` names, after the package's record and bytes were
    /// compared with it.
    fn exported(
        &self,
        binding: &Binding,
        request: &ImportRequest,
    ) -> Result<(SessionRecord, Package, SealedMove, Frozen), Refusal> {
        let (package, found) = self.store.read("", |tx| {
            let package = sealed_moves::package(tx.tx, &request.package.package_id)?;
            let found = match &package {
                Some(package) => sealed_moves::by_cut(tx.tx, &package.cut)?,
                None => None,
            };
            Ok((package, found))
        })?;
        let (Some(package), Some(found)) = (package, found) else {
            return Err(package_gone());
        };
        if self.is_expired(&package) {
            return Err(package_gone());
        }
        let source = self.movable(binding, &found.source)?;
        if found.move_id != request.move_id {
            return Err(package_invalid("move_mismatch"));
        }
        if package.bytes != request.package.bytes || package.sha256 != request.package.sha256 {
            return Err(package_invalid("digest_mismatch"));
        }
        let file = self.package_folder(&package.cut)?.join(PACKAGE_FILE);
        if std::fs::symlink_metadata(&file)
            .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
        {
            return Err(package_gone());
        }
        files::verify(&file, &package.sha256, || {
            package_invalid("digest_mismatch")
        })?;
        let frozen = found.frozen.clone().ok_or_else(package_gone)?;
        Ok((source, package, found, frozen))
    }

    /// Open every part as it is named, and look at its first and its last message.
    pub(super) async fn open_parts(&self, parts: &[SealedPart]) -> Result<(), Refusal> {
        for part in parts {
            let unreadable = |reason: &str| {
                refusal(
                    SealedHistoryRefusal::sealed_part_unreadable(&part.through, reason),
                    "a sealed part of the chat can't be read",
                )
            };
            let ends = self.closed_part_ends(part).await.map_err(|refused| {
                let reason = refused
                    .detail
                    .as_ref()
                    .and_then(|detail| detail["reason"].as_str());
                unreadable(reason.unwrap_or(errors::sealed_part_reasons::IO))
            })?;
            let last = (part.through.ordinal, part.through.mid.clone());
            if ends != Some((part.first, last)) {
                return Err(unreadable(errors::sealed_part_reasons::MISMATCH));
            }
        }
        Ok(())
    }

    async fn abort_move(&self, binding: &Binding, params: Value) -> Result<Value, Refusal> {
        #[derive(Deserialize, Serialize)]
        #[serde(deny_unknown_fields)]
        struct Request {
            move_id: String,
            request_key: String,
        }
        let request: Request = strict(params)?;
        length("move_id", &request.move_id, 128)?;
        let route = binding.session_ref()?;
        let asked = Asked::new(&route, ABORT, &request.request_key, &request)?;
        if request.move_id.starts_with("restore:") {
            return self
                .abort_restored_move(binding, &route, &request.move_id, &asked)
                .await;
        }
        if let Some(answer) = self.replay(&asked)? {
            return Ok(answer);
        }
        self.abort_elsewhere(binding, &route, &request.move_id)
            .await?;
        let found = self
            .store
            .read("", |tx| sealed_moves::by_move(tx.tx, &request.move_id))?;
        for found in found {
            // Another owner's move can have the same id. It isn't this caller's business.
            match self.movable(binding, &found.source) {
                Ok(_) => {}
                Err(error)
                    if matches!(
                        error.code.as_str(),
                        errors::HARNESS_MOVE_NOT_PERMITTED | "session_not_found"
                    ) =>
                {
                    continue
                }
                Err(error) => return Err(error),
            }
            let at_source = found.source == route;
            let _source = self.send_gate(&found.source).await;
            // A second preparation uses the same move id but a new session.
            // An abort addressed to the old destination cannot remove it.
            if !at_source
                && !self.store.read(&found.source, |tx| {
                    Ok(super::state::at_source(tx.tx, &found.source)?
                        .is_some_and(|(intent, _, _)| intent.destination == route))
                })?
            {
                continue;
            }
            if self
                .store
                .read(&found.source, |tx| {
                    sealed_moves::at_source(tx.tx, &found.source)
                })?
                .as_ref()
                != Some(&found)
            {
                continue;
            }
            if found.left && at_source && self.reopen_left(&found, &asked, None).await? {
                return Ok(json!({"lifted": "left"}));
            }
            self.undo_move(&found, at_source).await?;
        }
        self.conclude(&asked, Ok(json!({})))
    }

    /// Drop the staged destination of `found` and, at its source, also the packages and the
    /// freeze.
    async fn undo_move(&self, found: &SealedMove, at_source: bool) -> Result<(), Refusal> {
        if found.left {
            return Err(started());
        }
        let finish = super::restored::Finish {
            found: Some(found),
            reply: None,
        };
        let answer = self
            .abort_translation_held(&found.source, !at_source, at_source.then_some(&finish))
            .await
            .map_err(|refused| match refused.code.as_ref() {
                "harness_move_committed" => started(),
                _ => refused,
            })?;
        if at_source && answer["aborted"] == false {
            self.remove_package_files(&found.cut)?;
            self.store
                .cuts
                .db
                .with_conn_fenced(|tx| sealed_moves::forget(tx, &found.cut))
                .map_err(unavailable)?;
        }
        Ok(())
    }

    async fn leave_move(&self, binding: &Binding, params: Value) -> Result<Value, Refusal> {
        const METHOD: &str = ops::SEALED_HISTORY_LEAVE;
        let request: LeaveRequest = strict(params)?;
        length("move_id", &request.move_id, 128)?;
        let reference = binding.session_ref()?;
        let asked = Asked::new(&reference, METHOD, &request.request_key, &request)?;
        let _source = self.send_gate(&reference).await;
        self.movable(binding, &reference)?;
        // A reply from the backup also confirms the departure on this computer.
        let replay = self.replay(&asked)?;
        if !self
            .leave_move_source(&reference, &request.move_id, &asked)
            .await?
        {
            return Err(super::foreign::still_here());
        }
        if replay.is_none() {
            self.stop_left(&reference);
        }
        Ok(json!({}))
    }

    async fn release_part(&self, caller: &Principal, params: Value) -> Result<Value, Refusal> {
        const METHOD: &str = ops::SEALED_HISTORY_RELEASE_PART;
        let request: ReleasePartRequest = strict(params)?;
        let asked = Asked::new(NO_SESSION, METHOD, &request.request_key, &request)?;
        if let Some(answer) = self.replay(&asked)? {
            return Ok(answer);
        }
        let outcome = self.release_sealed_part(caller, &request, &asked).await;
        self.conclude(&asked, outcome)
    }
}

/// How many accepted messages haven't run yet. What the compaction provider queued for itself
/// isn't counted: it isn't the person's.
fn queued_in(tx: &Tx<'_>, session: &SessionRecord) -> rusqlite::Result<u64> {
    let sends = tx.live_sends_on::<SendRecord>(&session.lineage)?;
    let provider = session
        .compaction
        .as_ref()
        .map(|item| item.provider.as_str());
    let waiting = sends
        .iter()
        .filter(|send| {
            send.state == SendState::Accepted
                && send.not_delivered.is_none()
                && send
                    .delivered
                    .as_ref()
                    .is_none_or(|delivery| delivery.r#as == delivered_as::PENDING)
                && (provider.is_none() || send.sender.as_deref() != provider)
        })
        .count();
    Ok(waiting as u64)
}

fn source_advanced(newest: Option<&FreezeThrough>) -> Refusal {
    Refusal::new(
        errors::HARNESS_MOVE_SOURCE_ADVANCED,
        "the source's newest message isn't the one the move was prepared for",
        Some(json!({"newest_mid": newest.map(|newest| &newest.mid)})),
    )
}

/// The answer to an import, from what staging the destination answers. The only place that
/// says which move list the compaction provider reads.
fn staged_list(staged: Value) -> Result<ImportReply, Refusal> {
    serde_json::from_value(staged).map_err(unavailable)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn abort_does_not_finish_if_the_move_sources_record_cannot_be_read() {
        let (f, binding, reference) = crate::runner::agent_data::tests::idle_export().await;
        let key = reference.r#ref.as_str();
        f.store
            .with_conn_fenced(|tx| {
                sealed_moves::begin(tx, "test-cut", "test-move", key)?;
                tx.execute(
                    "UPDATE harness_runner_session SET record='{}' WHERE session_ref=?1",
                    [key],
                )
            })
            .unwrap();
        let params = json!({"move_id": "test-move", "request_key": "abort"});
        let refused = f.runner.abort_move(&binding, params).await.unwrap_err();
        assert_eq!(refused.code, errors::TRANSIENT);
        assert!(f
            .store
            .with_read(|conn| sealed_moves::at_source(conn, key))
            .unwrap()
            .is_some());
    }

    #[test]
    fn a_refused_member_is_named() {
        for (params, field) in [
            (json!({"move_id":"m","request_key":"k","more":1}), "more"),
            (json!({"move_id":"m"}), "request_key"),
            (
                json!({"move_id":"m","request_key":"k","sealed":{"to":{"harness":"pi","model":{"provider":"p","model":"m"},"x":1}}}),
                "x",
            ),
        ] {
            let refused = strict::<FreezeRequest>(params).unwrap_err();
            assert_eq!(refused.code, errors::INVALID_PARAMS);
            assert_eq!(refused.detail, Some(json!({ "field": field })));
        }
    }

    #[test]
    fn a_wait_that_passes_soon_by_itself_does_not_hold_up_a_switch() {
        use cortexkit_role_llm_runner::awaits::AwaitParty;
        let now = 1_000_000;
        let waits = |reason, next_ms| {
            let mut waits = RunAwaits::new(AwaitParty::Runner, now);
            waits.reason = Some(reason);
            waits.next_ms = next_ms;
            holds_up(&waits, now)
        };
        assert!(waits(RunReason::from(SPEND_LIMIT.to_owned()), None));
        assert!(!waits(RunReason::ConcurrencyFull, None));
        assert!(!waits(
            RunReason::ConcurrencyFull,
            Some(now + LONGEST_WAIT_MS)
        ));
        assert!(waits(
            RunReason::ConcurrencyFull,
            Some(now + LONGEST_WAIT_MS + 1)
        ));
    }

    #[test]
    fn only_refusals_that_stay_end_a_call() {
        let through = cortexkit_role_llm_runner::sealed::SealedThrough::new(4, "m", 1);
        let unreadable = |reason| {
            refusal(
                SealedHistoryRefusal::sealed_part_unreadable(&through, reason),
                "",
            )
        };
        assert!(ends_call(&unreadable("damaged")));
        assert!(ends_call(&package_invalid("sealed_mismatch")));
        for passes in [
            unreadable("key_unavailable"),
            not_frozen(),
            moving(),
            unavailable("the host isn't running"),
        ] {
            assert!(!ends_call(&passes), "{}", passes.code);
        }
    }

    #[test]
    fn the_calls_without_a_move_id_are_not_new() {
        for method in [FREEZE, ABORT, super::super::TRANSLATE, "session.send"] {
            let body = json!({"method": method, "params": {}}).to_string();
            assert_eq!(operation(body.as_bytes()), None, "{method}");
        }
        let body = json!({"method": "sealed_history.leave", "params": {}}).to_string();
        assert_eq!(operation(body.as_bytes()), Some(ops::SEALED_HISTORY_LEAVE));
    }
}
