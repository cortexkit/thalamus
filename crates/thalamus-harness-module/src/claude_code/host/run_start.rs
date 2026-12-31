//! The plan check on a run's first main-thread request: a waiting plan change meets its
//! reconcile point there, or is told to the model as a plan note.
use super::*;

impl ClaudeCodeHost {
    /// A request ending with a turn's prompt, entry id `prompt`, may be its run's first:
    /// the point where a waiting plan change meets its reconcile point, or else is told to
    /// the model as a plan note (`runner::plan_notes`). The prompt is landed first, so the
    /// runner knows the run and the message it starts with. Then, on the run's first
    /// request only:
    /// - a change whose tools the host put on the process between runs
    ///   ([`ClaudeCodeHost::install_tools`]) goes in effect when the request offers them
    ///   ([`Self::installed_tools`]);
    /// - the request's route (and, on a model with no note form, a system-text change)
    ///   or its first message, changed since the session's previous request, can make a
    ///   waiting change due, and so can a compatible tool version background discovery
    ///   found. A due change applies here when every tool name it offers is one the
    ///   process already lists: Claude Code calls a tool by the name it listed and doesn't
    ///   check its arguments, the tool lane runs the call on the change's definition, and
    ///   the gateway renders the change's definitions into this request. One that adds a
    ///   name can't apply here: the process can't call a name it hasn't listed, and this
    ///   request is already built. The run then goes ahead on the plan in effect and the
    ///   change applies before the next run's prompt ([`Host::applies_between_runs`]);
    /// - a change that keeps waiting is told in a plan note after the run's starting
    ///   message.
    ///
    /// Returns a hold when the request's tools do not match the process or its change.
    pub(super) async fn run_start_plan(
        &self,
        runner: &Runner,
        session: &Arc<Session>,
        request: &super::gateway::MainRequest<'_>,
        launched: &LaunchedPlan,
        prompt: &str,
    ) -> Result<Option<super::gateway::RenderPlan>, crate::runner::Refusal> {
        use super::gateway::RenderPlan;
        use crate::runner::plan_notes::{note_form, First, Protocol, RunStart};
        let reference = &session.reference;
        let missing_tools = || {
            let listed = plan_tools(&launched.tools);
            (!listed.is_empty()
                && !offered_tools(request.sent)
                    .keys()
                    .any(|name| listed.contains_key(name)))
            .then(|| RenderPlan::HeldForSelection {
                reason: super::gateway::HOST_POLICY_REFUSED,
                why: "the first request offers none of the plan's tools".into(),
            })
        };
        // `run_start_us` in the `gateway plan` line, in two parts: the wait for the run's
        // prompt to land in the session file, and the plan work after it.
        let begun = std::time::Instant::now();
        let landed = self.await_run_start(runner, session, prompt).await;
        let landed_us = begun.elapsed().as_micros();
        match landed {
            Landed::Started => {}
            // Claude Code's own note to go on with its turn: a step of the running run.
            Landed::Continues => {
                #[cfg(test)]
                {
                    *CONTINUATIONS
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .entry(reference.to_owned())
                        .or_default() += 1;
                }
                return Ok(missing_tools());
            }
            Landed::TimedOut => {
                #[cfg(test)]
                UNMATCHED_PROMPTS.lock().unwrap().insert(reference.clone());
                tracing::warn!(target: "claude_code", session = %reference, landed_us,
                    "a run's prompt didn't land in time; its first request waits on no plan change");
                return Ok(missing_tools());
            }
        }
        if !runner.run_first_request(reference)? {
            return Ok(missing_tools());
        }
        let route = format!("{PROVIDER}/{}", request.model);
        let form = note_form(Protocol::AnthropicMessages, request.model);
        let mut discover_now = runner
            // The runner's own run state decides (`RunStart::Runner`): the prompt has landed
            // and `run_first_request` checked this is the run's first request. The request's
            // own thinking mode decides whether an effort change lost the cache.
            .run_start_reconcile_with_thinking_mode(
                reference,
                Some(&route),
                form,
                RunStart::Runner,
                Some(super::gateway::thinking_mode(request.body)),
            )
            .await?;
        let first = First::Transcript {
            mid: super::gateway::first_entry(request.sent),
        };
        let mut offered = runner.run_start_surface(reference).await?;
        if offered["install"] != true
            && runner
                .reconcile_on_first_change(reference, &first, RunStart::Runner, false)
                .await?
        {
            discover_now = true;
            offered = runner.run_start_surface(reference).await?;
        }
        // A compatible tool version that background discovery found joins the surface at
        // the reconcile point, as on the hosts that install a surface per request.
        if discover_now {
            if let Some(surface) = runner.discover_run_start_surface(reference).await? {
                offered = surface;
            }
        }
        let generation = offered["generation"].as_u64().unwrap_or_default();
        let installing = session
            .installing
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        // A request can carry the due tools even when the host missed or recorded a
        // different install attempt. Verify the runner's offer before the older list.
        let took_due_tools = offered["install"] == true
            && (installing.is_some() || offered["tools"] != launched.tools)
            && offers_plan_tools(request.sent, &offered["tools"]);
        if took_due_tools {
            self.confirm_installed_tools(runner, session, generation, &offered["tools"])
                .await?;
        } else if let Some(hold) = missing_tools() {
            return Ok(Some(hold));
        } else {
            match installing {
                Some(change) if offered["install"] == true && change.generation == generation => {
                    if let Some(why) = self
                        .installed_tools(runner, session, request, change)
                        .await?
                    {
                        return Ok(Some(RenderPlan::HeldForTools(why)));
                    }
                }
                // The change the host put on the process is no longer the one due: the
                // process lists the plan in effect's tools again, and the next run's start
                // puts the change now due on it.
                Some(change) => self.put_back(session, &change),
                None if offered["install"] != true => {}
                None if offered["tools"] == launched.tools => {
                    runner
                        .confirm_surface(reference, generation, true, "")
                        .await?;
                }
                // Every name the change offers is one the process already lists, so its calls
                // dispatch as they are. The tool lane runs them on the change's definitions,
                // and the gateway renders those into this request, which reaches the change's
                // reconcile point: the prompt is being rebuilt here anyway.
                None if keeps_names(&offered["tools"], &launched.tools) => {
                    runner
                        .confirm_surface(reference, generation, true, "")
                        .await?;
                    self.install_in_request(session, &offered["tools"]);
                    tracing::info!(target: "claude_code", session = %reference, generation,
                    "a due plan change keeps the process's tool names; it applies in this run's first request");
                }
                None => {
                    tracing::info!(target: "claude_code", session = %reference, generation,
                    "a due plan change adds tools; this run goes ahead on the plan in effect, and the change applies before the next run");
                }
            }
        }
        if offered["install"] != true {
            runner
                .deliver_plan_note(reference, Some(&route), form)
                .await?;
        }
        // A change can bring the reminder for a forgotten answer into effect with this very
        // request, and the reminder needs to know what the request carries.
        let (_, answer_check) = runner.gateway_run_limits(reference)?;
        session.mark(|state| state.answer_check = answer_check);
        runner.record_request_first(reference, first).await?;
        tracing::info!(target: "claude_code", session = %reference, landed_us,
            plan_us = begun.elapsed().as_micros() - landed_us, "gateway run start");
        Ok(None)
    }
}
