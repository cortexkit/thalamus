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

use std::collections::HashMap;
use std::sync::Mutex;

use cortexkit_role_compaction::read::Entry;
use cortexkit_role_compaction::setup::ModelRef;

use super::*;
use crate::neutral::session::{Facts, StepPlan, SurfaceCounts};
use crate::neutral::views::WindowBase;

/// The text of a compaction marker the runner asks its host for. The model never reads
/// it: requests render from the view, which leaves the marker out.
const MARKER_TEXT: &str =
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
}

/// The previous model request of each session.
#[derive(Default)]
pub(crate) struct LastRequests(Mutex<HashMap<String, LastRequest>>);

/// A refusal on the `compaction-runner/v1` route, in the contract's own codes.
fn not_permitted(reason: &str) -> Refusal {
    Refusal::new(
        "compaction_not_permitted",
        "the caller is not this session's compaction provider",
        Some(json!({"reason": reason})),
    )
}

fn unavailable(message: impl Into<String>) -> Refusal {
    Refusal::new(super::steps::COMPACTION_UNAVAILABLE, &message.into(), None)
}

impl Runner {
    /// The session's provider, preset, model and the model's limits, or `None` when its
    /// plan names no compaction provider.
    async fn compaction_facts(&self, session: &SessionRecord) -> Result<Option<Facts>, Refusal> {
        let Some(item) = &session.compaction else {
            return Ok(None);
        };
        let model = session
            .host_model
            .clone()
            .or_else(|| session.launch.model.clone())
            .ok_or_else(|| unavailable("the session has no model"))?;
        let handle = session
            .host
            .as_ref()
            .ok_or_else(|| unavailable("the session's host isn't running"))?;
        let limits = self
            .host_for(session)?
            .model_limits(&session.key, &handle.id, &model)
            .await
            .map_err(|error| {
                unavailable(format!("the host's model limits are unreadable: {error}"))
            })?;
        let Some((context_window, Some(output_limit))) = limits else {
            return Err(unavailable("the host doesn't report the model's limits"));
        };
        let output_reserve = output_reserve(context_window, output_limit);
        Ok(Some(Facts {
            provider: item.provider.clone(),
            preset: item.preset.clone(),
            model: ModelRef::new(model.provider, model.id),
            context_window,
            output_reserve,
            surface: None,
        }))
    }

    /// The session's contract entries, numbered, and how they were read: the window
    /// after its applied view's cut ([`crate::neutral::views::WindowBase`]) when it has
    /// one, else every finished message on its active path, mapped from the host's own
    /// store by that harness's mapping (`crate::neutral::opencode2`, `crate::neutral::pi`).
    async fn compaction_entries(
        &self,
        session_ref: &str,
        session: &SessionRecord,
    ) -> Result<(Vec<Entry>, Option<WindowBase>), Refusal> {
        let (_, entries, window) = self.compaction_transcript(session_ref, session).await?;
        Ok((entries, window))
    }

    /// The host's stored messages of the session, oldest first, its numbered entries,
    /// and how both were read. A step reads only the window after the applied view's
    /// cut, so its work follows what the view keeps, not the session's whole history.
    /// It reads the whole transcript when there is no window yet, when the cut's entry
    /// is no longer on the session's path (a revert), and when a view names a message
    /// before the window.
    async fn compaction_transcript(
        &self,
        session_ref: &str,
        session: &SessionRecord,
    ) -> Result<(Vec<Value>, Vec<Entry>, Option<WindowBase>), Refusal> {
        let base = match self.compaction() {
            Some(compaction) => compaction
                .sessions
                .window_base(session_ref)
                .map_err(unavailable)?,
            None => None,
        };
        if let Some(base) = base {
            if let Some(rows) = self
                .host_rows(session_ref, session, Some(&base.through))
                .await?
            {
                let entries = self
                    .map_rows(session_ref, session, &rows, Some(&base))
                    .await?;
                let outside = self
                    .compaction()
                    .map(|compaction| {
                        compaction
                            .sessions
                            .reaches_outside(session_ref, &entries, Some(&base))
                    })
                    .transpose()
                    .map_err(unavailable)?
                    .unwrap_or(false);
                if !outside {
                    return Ok((rows, entries, Some(base)));
                }
            }
        }
        let rows = self
            .host_rows(session_ref, session, None)
            .await?
            .unwrap_or_default();
        let entries = self.map_rows(session_ref, session, &rows, None).await?;
        Ok((rows, entries, None))
    }

    /// The session's finished messages after message `after` on its active path (all of
    /// them when `after` is `None`), from the host, or from the harness's store for a
    /// host that doesn't list its transcript (Pi, whose extension hands entries over as
    /// they finish). `None` when `after` isn't on the path any more.
    async fn host_rows(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        after: Option<&str>,
    ) -> Result<Option<Vec<Value>>, Refusal> {
        let host = self.host_for(session)?;
        let handle = session
            .host
            .as_ref()
            .ok_or_else(|| unavailable("the session's host isn't running"))?;
        match host.transcript_after(&session.key, &handle.id, after).await {
            Ok(rows) => Ok(rows),
            Err(thalamus_harness::read_surface::ReadError::Unsupported) => {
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
        }
    }

    /// `rows` as numbered entries. Read as `window` says: the window's entries continue
    /// its cut's ordinals and numbers; the whole transcript is numbered from the first
    /// entry, as a moved session's numbering says ([`crate::neutral::number_session`]).
    async fn map_rows(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        rows: &[Value],
        window: Option<&WindowBase>,
    ) -> Result<Vec<Entry>, Refusal> {
        let known = self.compaction_known(session_ref, session, rows).await?;
        let first = window.map_or(1, |base| base.ordinal + 1);
        let mapped = match session.harness.as_str() {
            crate::opencode2::HARNESS => crate::neutral::opencode2::entries(rows, first, &known),
            "pi" => crate::neutral::pi::entries(rows, first, &known),
            other => {
                return Err(unavailable(format!(
                    "no compaction entry mapping for harness {other}"
                )))
            }
        };
        let mut entries = mapped.map_err(|unreadable| {
            Refusal::new(
                "transcript_unreadable",
                &format!(
                    "message {} can't be read as an entry: {}",
                    unreadable.message, unreadable.reason
                ),
                Some(json!({"mid": unreadable.message})),
            )
        })?;
        match window {
            Some(base) => crate::neutral::number(base.checkpoint, &mut entries),
            None => {
                let moved = match self.compaction() {
                    Some(compaction) => compaction
                        .sessions
                        .moved(session_ref)
                        .map_err(unavailable)?,
                    None => None,
                };
                crate::neutral::number_session(&mut entries, moved.as_ref());
            }
        }
        Ok(entries)
    }

    /// What the runner knows of the session's messages beyond the host's rows: which
    /// user messages a module's send delivered (a notice: a sender other than the
    /// session's owner, or a template send), and which view each reply was produced
    /// under. The owner's own prompts are the session's turns, not notices.
    async fn compaction_known(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        rows: &[Value],
    ) -> Result<crate::neutral::Known, Refusal> {
        let mut known = crate::neutral::Known::default();
        let owner = match &session.owner.principal {
            Principal::Reserved { module_id } => Some(module_id.as_str()),
            _ => None,
        };
        let delivered = self
            .store
            .read(session_ref, |tx| tx.delivered_messages())
            .map_err(|error| unavailable(format!("the runner store is unreadable: {error}")))?;
        known.notices = notice_origins(owner, delivered);
        // Sends delivered with a tool result (llm-runner's `tool_result` delivery): the
        // carrying tool part lists them in its `delivered` list, in delivery order, as
        // the compaction contract requires, so the provider sees what the model saw.
        let sends: Vec<SendRecord> = self
            .store
            .read(session_ref, |tx| tx.sends())
            .map_err(|error| unavailable(format!("the runner store is unreadable: {error}")))?;
        for (send, landing) in super::tool_result::landings(&sends, &session.lineage) {
            let Some(ordered) = send.ordered.as_ref() else {
                continue;
            };
            let text = landing
                .rendered
                .strip_prefix(super::tool_result::SEPARATOR)
                .unwrap_or(&landing.rendered);
            let mut item = cortexkit_role_compaction::part::Delivered::new(&ordered.sender, text);
            if let Some(template) = &ordered.template {
                item = item.with_template(template);
            }
            known
                .delivered
                .entry(landing.call_key.clone())
                .or_default()
                .push(item);
        }
        // Each host stamps a reply when its model starts writing it, after its request
        // was rendered: OpenCode 2 as the row's creation, Pi as the message's own time.
        let replies: Vec<(String, u64)> = match session.harness.as_str() {
            crate::opencode2::HARNESS => rows
                .iter()
                .filter(|row| row["type"] == "assistant")
                .filter_map(|row| {
                    Some((
                        row["id"].as_str()?.to_owned(),
                        row["time"]["created"].as_u64()?,
                    ))
                })
                .collect(),
            "pi" => rows
                .iter()
                .filter(|row| row["type"] == "message" && row["message"]["role"] == "assistant")
                .filter_map(|row| {
                    Some((
                        row["id"].as_str()?.to_owned(),
                        row["message"]["timestamp"].as_u64()?,
                    ))
                })
                .collect(),
            _ => Vec::new(),
        };
        if let Some(compaction) = self.compaction() {
            known.generated_under = compaction
                .sessions
                .generated_under(session_ref, &replies)
                .await
                .map_err(unavailable)?;
        }
        Ok(known)
    }

    /// The session's route to its compaction provider, bound to it under its scope.
    fn compaction_route(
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
    pub(crate) fn compaction_wrote(self: &Arc<Self>, session_ref: &str) {
        let runner = self.clone();
        let session_ref = session_ref.to_owned();
        tokio::spawn(async move {
            if let Err(refusal) = runner.compaction_notify(&session_ref).await {
                tracing::warn!(target: "runner", session = %session_ref, code = %refusal.code,
                    message = %refusal.message, "compaction notice not sent");
            }
        });
    }

    /// Send the session's compaction provider the notice it is owed, asking the host
    /// for a marker when one is due: what a stored batch of entries starts.
    pub(crate) async fn compaction_notify(&self, session_ref: &str) -> Result<(), Refusal> {
        let Some(session) = self.session(session_ref)? else {
            return Ok(());
        };
        if !self.implements_compaction_for(&session.harness) {
            return Ok(());
        }
        let Some(mut facts) = self.compaction_facts(&session).await? else {
            return Ok(());
        };
        let route = self.compaction_route(&session, &facts)?;
        let (rows, entries, window) = self.compaction_transcript(session_ref, &session).await?;
        // The notice reports what the session's newest request was handed besides its
        // messages.
        facts.surface = self.compaction().and_then(|compaction| {
            compaction
                .last_requests
                .0
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .get(session_ref)
                .and_then(|last| last.counts)
        });
        let compaction = self
            .compaction()
            .expect("checked by implements_compaction_for");
        // The host's own compaction marker for the applied view's cut: recorded once it's
        // in the transcript and finished, so this notice reports it, and asked for when
        // due.
        let host = self.host_for(&session)?;
        let markers = host.written_markers(&rows);
        let due = compaction
            .sessions
            .marker_due(
                session_ref,
                &markers,
                &entries,
                window.as_ref(),
                self.now(),
                || host.marker_id(),
            )
            .await
            .map_err(unavailable)?;
        if let (Some(marker), Some(handle)) = (due, session.host.as_ref()) {
            match host
                .place_marker(&session.key, &handle.id, &marker.id)
                .await
            {
                Ok(()) => tracing::info!(target: "runner", session = %session_ref,
                    marker = %marker.id, version = marker.version, "asked the host for a compaction marker"),
                Err(error) => tracing::warn!(target: "runner", session = %session_ref,
                    %error, "the host didn't take a compaction marker; asked again later"),
            }
        }
        compaction
            .sessions
            .wrote(
                session_ref,
                &facts,
                route.as_ref(),
                &entries,
                None,
                self.now(),
            )
            .await
            .map_err(unavailable)
    }

    /// The text and checkpoint of the compaction marker the session's host is writing:
    /// the one the runner asked for. `None` when it asked for none, so the host
    /// writes no compaction of its own.
    pub(crate) fn compaction_marker(&self, session_ref: &str) -> Result<Option<Value>, Refusal> {
        let Some(session) = self.session(session_ref)? else {
            return Ok(None);
        };
        let Some(compaction) = self.compaction() else {
            return Ok(None);
        };
        let Some(marker) = compaction
            .sessions
            .awaited_marker(session_ref)
            .map_err(unavailable)?
        else {
            return Ok(None);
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

    /// The host's stored messages below compaction marker `marker` that the applied
    /// view keeps: after its cut (all of them when it has none), oldest first. The host
    /// builds a request only from its newest marker on, so its plugin rebuilds these.
    pub(crate) async fn compaction_rows_below(
        &self,
        session_ref: &str,
        marker: &str,
    ) -> Result<Vec<Value>, Refusal> {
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
        let (rows, _, _) = self.compaction_transcript(session_ref, &session).await?;
        let end = rows
            .iter()
            .position(|row| row["id"] == marker)
            .ok_or_else(|| unavailable("the marker isn't in the session's transcript"))?;
        let start = match cut {
            Some(through) => rows[..end]
                .iter()
                .position(|row| row["id"] == through.as_str())
                .map_or(0, |at| at + 1),
            None => 0,
        };
        Ok(rows[start..end].to_vec())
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

    /// Before a model request of the session: Setup when its provider doesn't manage
    /// it yet, a ride when the request rewrites the cache anyway or wouldn't fit, then
    /// the plan the request renders. `surface` digests the request's system text and
    /// tools, and `surface_text` holds them (the system text, and the tool definitions'
    /// JSON) so their token counts go on the session's next notice. `None` for a session
    /// whose plan names no compaction provider.
    ///
    /// When the provider manages no view of the session, after a refused or unanswered
    /// Setup with none applied, the step must not reach the model (W1.3a): this records
    /// the refusal against the session's active run, which then ends `error` with
    /// `compaction_unavailable`, and answers it.
    ///
    /// `rendered_at_ms` is when the host renders the request, by the host's own clock:
    /// its reply is stamped later, so the reply is attributed to this request's view.
    pub(crate) async fn compaction_step(
        &self,
        session_ref: &str,
        surface: &str,
        surface_text: Option<(&str, &str)>,
        rendered_at_ms: Option<u64>,
    ) -> Result<Option<StepPlan>, Refusal> {
        let session = self
            .session(session_ref)?
            .ok_or_else(|| Refusal::invalid("session_id"))?;
        let Some(facts) = self.compaction_facts(&session).await? else {
            return Ok(None);
        };
        let refuse = |runner: &Runner, refusal: Refusal| {
            runner.refuse_step(session_ref, super::steps::COMPACTION_UNAVAILABLE);
            refusal
        };
        if !self.implements_compaction_for(&session.harness) {
            return Err(refuse(self, unavailable("this host can't render a view")));
        }
        let route = self.compaction_route(&session, &facts)?;
        // A session moved here from another host has its provider's first view waiting
        // to be installed before its first step; a step never runs without it.
        if let Err(refusal) = self.install_moved_view(session_ref, &session, &facts).await {
            return Err(refuse(self, refusal));
        }
        let (entries, window) = match self.compaction_entries(session_ref, &session).await {
            Ok(read) => read,
            Err(refusal) => return Err(refuse(self, refusal)),
        };
        let compaction = self
            .compaction()
            .expect("checked by implements_compaction_for");
        let now = self.now();
        let last = compaction
            .last_requests
            .0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session_ref)
            .cloned();
        // The system text and tools; `before_step` adds the history the view renders.
        let request_tokens = surface_text.map_or(0, |(system, tools)| {
            u64::try_from((system.len() + tools.len()) / 4).unwrap_or(u64::MAX)
        });
        let before = crate::neutral::rides::Before {
            now_ms: now,
            model: &facts.model,
            previous_model: last.as_ref().map(|last| &last.model),
            surface,
            previous_surface: last.as_ref().map(|last| last.surface.as_str()),
            account_changed: false,
            request_tokens,
            usable_tokens: facts.context_window.saturating_sub(facts.output_reserve),
        };
        let step = compaction
            .sessions
            .before_step(
                session_ref,
                &facts,
                route.as_ref(),
                &before,
                &entries,
                window.as_ref(),
            )
            .await
            .map_err(|error| refuse(self, unavailable(error)))?;
        if let Some(at_ms) = rendered_at_ms.filter(|_| step.managed) {
            // What the model is shown under each number, kept for the output references
            // its reply makes: every newly numbered part, and which numbers this request
            // shows.
            compaction
                .sessions
                .record_numbers(session_ref, at_ms, &entries)
                .map_err(unavailable)?;
            compaction
                .sessions
                .rendered(
                    session_ref,
                    at_ms,
                    Some(step.plan.shown(&entries)),
                    Some(step.estimate),
                )
                .await
                .map_err(unavailable)?;
        }
        if !step.managed {
            return Err(refuse(
                self,
                unavailable(format!("{} manages no view of the session", facts.provider)),
            ));
        }
        compaction
            .last_requests
            .0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(
                session_ref.to_owned(),
                LastRequest {
                    model: facts.model.clone(),
                    surface: surface.to_owned(),
                    counts: surface_text.and_then(|(system, tools)| {
                        SurfaceCounts::count(&facts.model, system, tools)
                    }),
                },
            );
        Ok(Some(step))
    }

    /// Install the first view of a session moved here from another host, if one waits
    /// for it in the module's moved-views folder (`install-moved-view` puts it there):
    /// checked as `session.apply_view` checks a view, then applied with the numbering
    /// checkpoint its provider gave, and the waiting file removed. A session that already
    /// holds its moved view only has a leftover file removed. A view that is refused stays
    /// waiting, and the step is refused, so the moved history never reaches the model
    /// uncompacted.
    async fn install_moved_view(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        facts: &Facts,
    ) -> Result<(), Refusal> {
        let compaction = self
            .compaction()
            .ok_or_else(|| unavailable("this module holds no compaction state"))?;
        let Some(dir) = &compaction.moved_views else {
            return Ok(());
        };
        let Some(waiting) =
            crate::moved_view::waiting(dir, &session.session).map_err(unavailable)?
        else {
            return Ok(());
        };
        if compaction
            .sessions
            .moved(session_ref)
            .map_err(unavailable)?
            .is_none()
        {
            // A session that holds no view yet has no window: this reads its whole
            // transcript, which the first view's cut is checked against.
            let (entries, _) = self.compaction_entries(session_ref, session).await?;
            let version = waiting.view.version;
            if let Err(refusal) = compaction
                .sessions
                .install_moved(
                    session_ref,
                    facts,
                    waiting.view,
                    waiting.tag_checkpoint,
                    &entries,
                )
                .await
            {
                tracing::warn!(target: "runner", session = %session_ref, version,
                    refusal = ?refusal, "a moved session's first view was refused; its steps are refused until one installs");
                return Err(unavailable(format!(
                    "the moved session's first view was refused: {refusal:?}"
                )));
            }
            tracing::info!(target: "runner", session = %session_ref, version,
                checkpoint = waiting.tag_checkpoint, "installed a moved session's first view");
        }
        if let Err(error) = crate::moved_view::remove(dir, &session.session) {
            tracing::warn!(target: "runner", session = %session_ref, %error,
                "an installed moved view's file was not removed; removed at the next step");
        }
        Ok(())
    }

    /// Record that the active run's step was refused for `reason`, so the run ends with
    /// it once the host reports the step stopped.
    ///
    /// The run is the active one, or else the newest still `pending`: a host can refuse
    /// a step before the runner has seen that run's prompt land (OpenCode 2 starts the
    /// step as soon as it stores the prompt), and the run stays `pending` until then.
    pub(crate) fn refuse_step(&self, session_ref: &str, reason: &str) {
        let run = self.store.read(session_ref, |tx| {
            let runs = tx.live_runs::<RunRecord>()?;
            let newest = |state: &str| {
                runs.iter()
                    .rev()
                    .find(|run| run.state == state)
                    .map(|run| run.run_id.clone())
            };
            Ok(newest("active").or_else(|| newest("pending")))
        });
        if let Ok(Some(run_id)) = run {
            self.set_step_refusal(
                session_ref,
                Some(StepRefusal {
                    run_id,
                    reason: reason.to_owned(),
                }),
            );
        }
    }

    /// One call of the session's compaction provider on its `compaction-runner/v1` route.
    /// Only the provider the session's applied plan names may call it (W2.5).
    pub(crate) async fn compaction_serve(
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
        let session = self
            .session(&session_ref)?
            .ok_or_else(|| not_permitted("session_not_held"))?;
        match &session.compaction {
            None => return Err(not_permitted("no_compaction_item")),
            Some(item) if item.provider != caller => {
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
        // Only reads and views read the transcript: the window first, and the whole
        // transcript when the window can't answer (a read before it, a view naming a
        // message before it).
        let reads = matches!(
            method,
            cortexkit_role_compaction::ops::SESSION_ENTRIES
                | cortexkit_role_compaction::ops::SESSION_APPLY_VIEW
        );
        let (entries, window) = if reads {
            self.compaction_entries(&session_ref, &session).await?
        } else {
            (Vec::new(), None)
        };
        let compaction = self
            .compaction()
            .expect("checked by implements_compaction_for");
        let wire = |refusal: cortexkit_role_compaction::wire::Refusal| {
            Refusal::new(&refusal.code, &refusal.message, refusal.detail)
        };
        if let Some(answer) = compaction
            .sessions
            .serve(
                &session_ref,
                &facts,
                method,
                params.clone(),
                &entries,
                window.as_ref(),
            )
            .await
            .map_err(wire)?
        {
            return Ok(answer);
        }
        let rows = self
            .host_rows(&session_ref, &session, None)
            .await?
            .unwrap_or_default();
        let entries = self.map_rows(&session_ref, &session, &rows, None).await?;
        compaction
            .sessions
            .serve(&session_ref, &facts, method, params, &entries, None)
            .await
            .map_err(wire)?
            .ok_or_else(|| unavailable("the whole transcript didn't answer the call"))
    }
}

/// The notice origin of each delivered message, from `(message id, sender, template)`
/// of the sends that delivered them: every send but the session owner's own plain
/// prompts, which are the session's turns.
fn notice_origins(
    owner: Option<&str>,
    delivered: Vec<super::store::DeliveredMessage>,
) -> HashMap<String, cortexkit_role_compaction::read::NoticeOrigin> {
    let mut notices = HashMap::new();
    for (mid, sender, template) in delivered {
        let Some(sender) = sender else { continue };
        if template.is_none() && owner == Some(sender.as_str()) {
            continue;
        }
        let mut origin = cortexkit_role_compaction::read::NoticeOrigin::new(sender);
        if let Some(template) = template {
            origin = origin.with_template(template);
        }
        notices.insert(mid, origin);
    }
    notices
}

/// The tokens the runner keeps free for a reply (W3.4): the model's output limit, but
/// never more than half its window. Some catalogs give a model an output limit as large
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
    /// The owner's plain prompts are turns; a module's send, or any template send, is
    /// a notice naming its sender and template.
    #[test]
    fn only_sends_other_than_the_owners_prompts_are_notices() {
        let delivered = vec![
            ("turn".to_owned(), Some("prefrontal-core".to_owned()), None),
            (
                "owner_template".to_owned(),
                Some("prefrontal-core".to_owned()),
                Some("wake".to_owned()),
            ),
            (
                "reminder".to_owned(),
                Some("magic-context".to_owned()),
                None,
            ),
            ("unknown".to_owned(), None, None),
        ];
        let notices = super::notice_origins(Some("prefrontal-core"), delivered);
        assert_eq!(notices.len(), 2, "{notices:?}");
        assert_eq!(notices["owner_template"].template.as_deref(), Some("wake"));
        assert_eq!(notices["reminder"].sender, "magic-context");
        assert_eq!(notices["reminder"].template, None);
    }
}

/// The part numbers a request shows, by message id and part id.
struct ShownParts(BTreeMap<(String, String), u64>);

impl super::delivery::PartNumbers for ShownParts {
    fn number_of(&self, mid: &str, part: &str) -> Option<u64> {
        self.0.get(&(mid.to_owned(), part.to_owned())).copied()
    }
}
