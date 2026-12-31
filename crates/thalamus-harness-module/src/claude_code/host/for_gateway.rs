//! What the loopback gateway asks of the host about the chats whose requests pass through it.

use super::*;

/// The gateway asks which hosted session a model request comes from, and routes its
/// account through the runner as the hosts' auth plugins do.
#[async_trait]
impl gateway::GatewaySessions for ClaudeCodeHost {
    async fn gateway_credential_refused(
        &self,
        session_ref: &str,
        sequence: u64,
        refusal: crate::routing::GatewayCredentialRefused,
    ) {
        if let Some(runner) = self.runner() {
            runner.gateway_credential_refused(session_ref, sequence, &refusal);
        }
    }
    fn session(&self, claude_session_id: &str) -> Option<gateway::HostedSession> {
        let session = self.by_claude_id(claude_session_id)?;
        let secret = session
            .launch_secret
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()?;
        Some(gateway::HostedSession {
            session_ref: session.reference.clone(),
            launch_secret: secret,
            image_notes: session.image_notes.clone(),
            continuations_out: session.continuations_out,
            resume_continuations_out: session.resume_continuations.load(Ordering::Acquire) != 0,
        })
    }

    fn hosts(&self, session_ref: &str) -> bool {
        self.sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .has_reference(session_ref)
    }

    async fn step_model(
        &self,
        session_ref: &str,
        sent: &Value,
        headers: &hyper::HeaderMap,
    ) -> Result<gateway::StepModel, String> {
        self.step_model_of(session_ref, sent, headers).await
    }

    async fn trial_answered(&self, session_ref: &str) {
        if let Some(runner) = self.runner() {
            runner.model_request_answered(session_ref).await;
        }
    }

    async fn trial_refused(
        &self,
        session_ref: &str,
        failure: crate::runner::model_change::RequestFailure,
        sent: &Value,
        headers: &hyper::HeaderMap,
    ) -> Option<gateway::Shape> {
        self.trial_refused_of(session_ref, failure, sent, headers)
            .await
    }

    fn stated_efforts(&self, session_ref: &str) -> Vec<gateway::StatedEffort> {
        self.by_reference(session_ref)
            .map(|session| session.stated_efforts())
            .unwrap_or_default()
    }

    fn effort_stated(&self, session_ref: &str, change: gateway::EffortChange) {
        if let Some(session) = self.by_reference(session_ref) {
            session.effort_stated(change);
        }
    }

    async fn resume_merge(&self, session_ref: &str, hash: &str, last: bool) -> bool {
        self.proves_resume_merge(session_ref, hash, last).await
    }

    async fn stop_cuts(
        &self,
        session_ref: &str,
        sent: &Value,
    ) -> Result<Vec<(usize, super::super::journal::stopped::Cut)>, String> {
        self.cuts_of_stops(session_ref, sent).await
    }

    fn admitted_run(&self, session_ref: &str) -> Result<Option<AdmittedRun>, &'static str> {
        let run = self
            .runner()
            .ok_or("the session's runner is not attached")?
            .admitted_run(session_ref)
            .map_err(|_| "the session's admitted run could not be read")?;
        let Some(session) = self.by_reference(session_ref) else {
            return Ok(run.map(|run| AdmittedRun::named(run.run_id)));
        };
        let mut state = session.state.lock().unwrap_or_else(|p| p.into_inner());
        Ok(state.provider_400.for_run(run.map(|run| run.run_id)))
    }

    async fn account_for(
        &self,
        session_ref: &str,
        provider: &str,
        model: &str,
        hold_wait_max_s: u64,
    ) -> crate::routing::Admission {
        match self.runner() {
            Some(runner) => {
                // The gateway forwards nothing when routing gives it no account: it
                // answers Claude Code itself (`gateway::credential`), so a refusal here
                // kept the request from being sent. A capacity refusal holds the request
                // until routing's reset and asks again. Hyper drops this future when
                // Claude Code gives up on the request, which ends the wait with it, so
                // nothing else needs to abort it.
                runner
                    .admit_account_until_capacity(
                        session_ref,
                        provider,
                        model,
                        Some(hold_wait_max_s),
                        None,
                        std::future::pending::<()>(),
                    )
                    .await
            }
            // Without the runner there is no relay to routing, and no run either.
            None => crate::routing::Admission::NoRouter,
        }
    }

    async fn main_account_for(
        &self,
        session_ref: &str,
        run_id: &str,
        messages_digest: &str,
        provider: &str,
        model: &str,
        hold_wait_max_s: u64,
    ) -> crate::routing::Admission {
        match self.runner() {
            // Holds and capacity waits as `account_for`. An ordinary main step can reuse
            // an eligible choice; a matching spend-resume grant takes precedence.
            Some(runner) => {
                runner
                    .admit_claude_main(
                        session_ref,
                        run_id,
                        messages_digest,
                        provider,
                        model,
                        Some(hold_wait_max_s),
                        false,
                        std::future::pending::<()>(),
                    )
                    .await
            }
            None => crate::routing::Admission::NoRouter,
        }
    }

    async fn spend_gate(
        &self,
        session_ref: &str,
        run_id: &str,
        messages_digest: &str,
        credential_id: Option<&str>,
    ) -> crate::claude_code::spend_gate::Answer {
        match self.runner() {
            Some(runner) => {
                crate::claude_code::spend_gate::spend_gate(
                    &runner,
                    session_ref,
                    run_id,
                    messages_digest,
                    credential_id,
                )
                .await
            }
            // Without the runner there are no spending limits to ask, and no run either.
            None => crate::claude_code::spend_gate::Answer::Forward { step_token: None },
        }
    }

    async fn account_for_request(
        &self,
        session_ref: &str,
        request_id: &str,
        provider: &str,
        model: &str,
        hold_wait_max_s: u64,
        main: Option<(&str, &str)>,
    ) -> crate::routing::Admission {
        let Some(runner) = self.runner() else {
            return crate::routing::Admission::NoRun;
        };
        if let Some((run, digest)) = main {
            runner
                .admit_claude_request(
                    session_ref,
                    run,
                    digest,
                    provider,
                    model,
                    Some(hold_wait_max_s),
                    false,
                    std::future::pending::<()>(),
                    Some(request_id),
                )
                .await
        } else {
            runner
                .admit_gateway_request(
                    session_ref,
                    provider,
                    model,
                    Some(hold_wait_max_s),
                    None,
                    Some(request_id),
                    false,
                    std::future::pending::<()>(),
                )
                .await
        }
    }

    fn spend_paused(&self, session_ref: &str) {
        let Some(session) = self.by_reference(session_ref) else {
            return;
        };
        Self::stop_paused_generation(session, "spend_limit");
    }

    async fn route_account(&self, session_ref: &str, request: Value) -> Value {
        match self.runner() {
            Some(runner) => runner.route_account(session_ref, &request).await,
            None => Value::Null,
        }
    }

    async fn bill_attempt(&self, session_ref: &str, report: Value, run_id: Option<&str>) {
        if let Some(runner) = self.runner() {
            runner.take_gateway_report(session_ref, report, run_id);
        }
    }

    async fn rate_limited_for(
        &self,
        session_ref: &str,
        sequence: u64,
        limit: crate::routing::RateLimited,
        request_id: &str,
        started_at_ms: u64,
        observed_at_ms: u64,
    ) {
        if let Some(runner) = self.runner() {
            runner.rate_limited_for(
                session_ref,
                sequence,
                &limit,
                Some(request_id),
                Some(started_at_ms),
                Some(observed_at_ms),
            );
        }
    }

    async fn account_after_limit(
        &self,
        session_ref: &str,
        provider: &str,
        model: &str,
        request: crate::runner::routing::LimitedRequest<'_>,
    ) -> Option<crate::routing::Choice> {
        // As for a first question, Claude Code giving up on the request ends the wait.
        self.runner()?
            .admit_after_limit(
                session_ref,
                provider,
                model,
                request,
                std::future::pending::<()>(),
            )
            .await
    }

    fn provider_request_started(&self, session_ref: &str) {
        if let Some(session) = self.by_reference(session_ref) {
            session
                .state
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .refusal = None;
        }
        if let Some(runner) = self.runner() {
            runner.claude_code_request_started(session_ref);
            runner.note_gateway_attempt(
                session_ref,
                crate::routing::GatewayAttempt::AwaitingResponse,
            );
            runner.host_retry_cleared(session_ref);
        }
    }

    /// Each main-thread request is rendered from the plan last applied
    /// ([`gateway::Rendering`]): the plan's system text in place of the text this
    /// launch was given, the plan notes the runner lists, and the sends the session's
    /// history carries on tool results ([`Self::request_sends`]). A run's first request is
    /// where a waiting plan change meets its reconcile point or is told as a plan note
    /// ([`Self::run_start_plan`]).
    /// A process started with no tool definitions (a session admitted with `tools: []`,
    /// whose plan surface offers none) offers the model no tool.
    fn offers_tools(&self, session_ref: &str) -> bool {
        let Some(session) = self.by_reference(session_ref) else {
            return true;
        };
        let launched = session
            .launched
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        !launched.is_some_and(|launched| launched.tools.as_array().is_some_and(Vec::is_empty))
    }

    fn exact_output_limit(&self, session_ref: &str, run_id: &str) -> Result<Option<u64>, String> {
        self.runner()
            .ok_or_else(|| "the runner isn't attached".to_owned())?
            .exact_output_limit(session_ref, run_id)
            .map_err(|refusal| refusal.message)
    }

    fn run_temperature(&self, session_ref: &str, run_id: &str) -> Result<Option<f64>, String> {
        self.runner()
            .ok_or_else(|| "the runner isn't attached".to_owned())?
            .run_temperature(session_ref, run_id)
            .map_err(|refusal| refusal.message)
    }

    async fn render_plan(
        &self,
        session_ref: &str,
        request: &gateway::MainRequest<'_>,
    ) -> gateway::RenderPlan {
        use gateway::{Note, RenderPlan, Rendering};
        // Where a rendered request's planning time goes, logged as one `gateway plan` line
        // beside the gateway's own `gateway step` line, whose `plan_us` is the whole of it.
        let begun = std::time::Instant::now();
        let mut mark = begun;
        let mut lap = || {
            let now = std::time::Instant::now();
            let spent = now.duration_since(mark).as_micros();
            mark = now;
            spent
        };
        if let Some(session) = self.by_reference(session_ref) {
            session.mark(|state| state.gateway_seen = true);
        }
        #[cfg(test)]
        if AS_WRITTEN
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains(session_ref)
        {
            return RenderPlan::AsWritten;
        }
        let unavailable = |why: &str| RenderPlan::Unavailable(why.to_owned());
        let Some(session) = self.by_reference(session_ref) else {
            return unavailable("the session is no longer hosted");
        };
        let Some(runner) = self.runner() else {
            return unavailable("the runner isn't attached");
        };
        // The limits the session froze when it was admitted hold every run of it.
        let (limits, answer_check) = match runner.gateway_run_limits(session_ref) {
            Ok(limits) => limits,
            Err(refusal) => return unavailable(&refusal.message),
        };
        session.mark(|state| state.answer_check = answer_check);
        // A run that already took the model steps its limit allows takes no more: the
        // request after its last step never reaches the model, and its turn is stopped.
        if let Some(max) = limits.max_steps {
            let taken = session
                .steps
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .completed
                .len() as u64;
            if taken >= max {
                return RenderPlan::HeldAtStepLimit(format!(
                    "its run already took {taken} model steps, and its step limit is {max}"
                ));
            }
        }
        // An answer the output cap cut ends its run at the cap: Claude Code asking the
        // model to go on with it never reaches the model, and its turn is stopped.
        if let Some(cap) = limits.max_output_tokens {
            if gateway::continues_cut_answer(request.sent) {
                return RenderPlan::HeldAtOutputCap(format!(
                    "it goes on with an answer the run's output cap of {cap} tokens cut"
                ));
            }
        }
        let incomplete = request.sent["messages"].as_array().and_then(|messages| {
            let last = messages.iter().rfind(|entry| entry["role"] != "system")?;
            let codec =
                crate::runner::store::entry_codec::for_harness(super::super::HARNESS).ok()?;
            codec.incomplete_results(last).into_iter().next()
        });
        if incomplete.is_some() || gateway::fresh_result(request.sent).is_some() {
            // The journal, not the gateway's rendered request, proves the preceding
            // reply ended at length with an incomplete call. Claude Code can send the
            // next request before its tool-result row is visible to the journal reader.
            let deadline = Instant::now() + JOURNAL_WAIT;
            loop {
                self.sync(&session).await;
                let Some(id) = incomplete else { break };
                match runner.cut_result_seen(session_ref, id) {
                    Ok(true) => break,
                    Ok(false) if Instant::now() >= deadline => break,
                    Ok(false) => tokio::time::sleep(KEY_POLL).await,
                    Err(error) => return unavailable(&error.message),
                }
            }
            let cut = match runner.step_limits(session_ref) {
                Ok(cut) => cut,
                Err(error) => return unavailable(&error.message),
            };
            if cut["tool_loop"] == true {
                return RenderPlan::HeldForSelection {
                    reason: cortexkit_role_llm_runner::errors::provider_codes::TOOL_LOOP,
                    why: "the runner ended the run before repeating the tool call".into(),
                };
            }
            if cut["three_cuts"] == true {
                let Some(run) = cut["run_id"].as_str() else {
                    return unavailable("the cut step has no run");
                };
                if let Err(error) = runner.end_guarded_run(
                    session_ref,
                    run,
                    cortexkit_role_llm_runner::errors::provider_codes::OUTPUT_LIMIT,
                ) {
                    return unavailable(&error.message);
                }
                return RenderPlan::HeldAtOutputCap(
                    "three consecutive steps ended at the output limit with incomplete tool arguments".into(),
                );
            }
        }
        // A request must go to the model, and at the effort, its run selected: the mod's
        // hook sets them, and falls back to Claude Code's own when it can't read them.
        let selection = session
            .selection
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let mismatch = selection
            .as_ref()
            .and_then(|selection| selection_mismatch(selection, request.model, request.sent));
        if let Some((reason, why)) = mismatch {
            match self.has_model_of(&runner, session_ref, request.sent).await {
                Ok(true) => {}
                Ok(false) => return RenderPlan::HeldForSelection { reason, why },
                Err(refusal) => return unavailable(&refusal.message),
            }
        }
        let Some(launched) = session
            .launched
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
        else {
            return unavailable("no launch of the session's process is known");
        };
        let checks_us = lap();
        let prompt = gateway::turn_prompt(request.sent);
        let run_start = prompt.is_some();
        if let Some(prompt) = prompt {
            match self
                .run_start_plan(&runner, &session, request, &launched, &prompt)
                .await
            {
                Ok(None) => {}
                Ok(Some(hold)) => return hold,
                Err(refusal) => return unavailable(&refusal.message),
            }
        }
        let run_start_us = lap();
        let sends = match self.request_sends(&runner, &session, request).await {
            Ok(sends) => sends,
            Err(why) => return unavailable(&why),
        };
        let sends_us = lap();
        let answers = Self::answers(&session, request.sent, &sends).await;
        let answers_us = lap();
        let surface = match runner.surface_in_effect(session_ref).await {
            Ok(surface) => surface,
            Err(refusal) => return unavailable(&refusal.message),
        };
        let surface_us = lap();
        let notes = match runner.listed_plan_notes(session_ref) {
            Ok(notes) => notes,
            Err(refusal) => return unavailable(&refusal.message),
        };
        let notes_us = lap();
        // The text Claude Code sends for the plan: its own record of it, the session
        // file's prompt snapshot, once it wrote one, and before that what this launch
        // was given.
        let (notes, (plan_text, plan_text_from)) = {
            let journal = match session.refreshed_journal().await {
                Ok(journal) => journal,
                Err(error) => return unavailable(&error.to_string()),
            };
            let notes = notes
                .into_iter()
                .map(|note| Note {
                    request_after: journal.request_note_anchor(&note.after),
                    after: note.after,
                    texts: note.texts,
                })
                .collect();
            let plan = match journal.prompt_snapshot() {
                None => (launched.system, "the launch's --system-prompt-file"),
                Some(Some([text])) => (text.clone(), "the session file's prompt snapshot"),
                Some(texts) => {
                    tracing::warn!(target: "claude_code", session = %session_ref,
                        texts = texts.map_or(0, <[String]>::len),
                        "the session file's prompt snapshot doesn't hold one system text");
                    return RenderPlan::Held(format!(
                        "the session file's prompt snapshot holds {} system texts, not one",
                        texts.map_or(0, <[String]>::len)
                    ));
                }
            };
            (notes, plan)
        };
        let journal_us = lap();
        #[cfg(test)]
        let plan_text = PLAN_TEXTS
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session_ref)
            .cloned()
            .unwrap_or(plan_text);
        let definitions = surface["tools"].as_array().cloned().unwrap_or_default();
        self.observe_submit_surface(&runner, &session, &definitions);
        // Compare what the model will receive, not Claude Code's saved definitions.
        // On routes whose thinking signatures bind to the tools, a changed definition
        // makes the signed thinking before it unusable. The runner then moves the
        // session's signed floor, the newest entry at or before which every request
        // strips signed thinking.
        let forwarded = match gateway::render_tool_definitions(
            request.body,
            &definitions,
            &gateway::offered_plan_names(request.sent),
        )
        .and_then(|body| serde_json::from_slice::<Value>(&body).map_err(|error| error.to_string()))
        {
            Ok(forwarded) => forwarded,
            Err(why) => return unavailable(&why),
        };
        if let Err(refusal) = runner.observe_offered_tools(session_ref, &forwarded).await {
            return unavailable(&refusal.message);
        }
        let tools_us = lap();
        tracing::info!(target: "claude_code", session = %session_ref, run_start,
            whole_us = begun.elapsed().as_micros(), checks_us, run_start_us, sends_us,
            answers_us, surface_us, notes_us, journal_us, tools_us, "gateway plan");
        RenderPlan::Render(Box::new(Rendering {
            plan_text,
            plan_text_from,
            claude_version: Some(launched.version),
            system: surface["system_text"]
                .as_str()
                .unwrap_or_default()
                .to_owned(),
            tools: definitions,
            notes,
            sends,
            answers,
            max_tokens: limits.max_output_tokens,
            generation: surface["generation"].as_u64(),
            effort_keeps_cache: runner.run_keeps_cache_on_effort(session_ref),
            media_limits: runner.request_media_limits(session_ref).await.map(Box::new),
            cache_ttl: runner
                .request_cache(session_ref)
                .ok()
                .flatten()
                .and_then(|cache| cache.ttl),
            account: None,
        }))
    }

    /// A request that can't be rendered was held: its turn is stopped, so Claude Code
    /// drops the request. One held for its plan text or its run's selection ends its run
    /// with `reason`; one held for its tools ends its run as [`Self::installed_tools`]
    /// already recorded; one held at its run's step limit ends its run `max_steps`, as the
    /// runner tells from the run's last step, which asked for calls; one going on with an
    /// answer the output cap cut ends its run `completed`, as the runner tells from that
    /// answer's finish.
    async fn held(&self, session_ref: &str, reason: &str) {
        let Some(session) = self.by_reference(session_ref) else {
            return;
        };
        if reason == gateway::HOST_POLICY_REFUSED {
            self.policy_refused(
                &session,
                "the first request offers none of the plan's tools",
            );
            Self::stop_process(&session).await;
            return;
        }
        if ![
            gateway::TOOLS_MISMATCH,
            gateway::MAX_STEPS_REACHED,
            gateway::OUTPUT_LIMIT_REACHED,
            cortexkit_role_llm_runner::errors::provider_codes::TOOL_LOOP,
        ]
        .contains(&reason)
        {
            if let Some(runner) = self.runner() {
                runner.refuse_step(session_ref, reason);
            }
        }
        if let Err(error) = self.interrupt_session(&session).await {
            tracing::warn!(target: "claude_code", session = %session_ref, ?error,
                "the turn of a held request couldn't be stopped");
        }
    }

    async fn notes_missing(&self, session_ref: &str, after: &[String]) {
        if let Some(runner) = self.runner() {
            runner.plan_notes_lost(session_ref, after).await;
        }
    }

    fn thinking_budget_lowered(&self, session_ref: &str, written: u64, sent: u64) {
        let Some(session) = self.by_reference(session_ref) else {
            return;
        };
        let first = !std::mem::replace(
            &mut session
                .steps
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .budget_lowered_logged,
            true,
        );
        if first {
            tracing::info!(target: "claude_code", session = %session_ref, written, sent,
                "the session's output cap lowered its run's thinking budget, as OpenCode 2 does, so Anthropic takes its requests");
        }
    }

    fn provider_answered(
        &self,
        session_ref: &str,
        status: u16,
        retry_after_secs: Option<f64>,
        retry_at_ms: Option<u64>,
    ) {
        if let Some(session) = self.by_reference(session_ref) {
            let mut state = session.state.lock().unwrap_or_else(|p| p.into_inner());
            state.refusal = (!(200..300).contains(&status)).then_some((status, retry_after_secs));
            state.unreached = None;
            state.lost_login = None;
        }
        if let Some(runner) = self.runner() {
            use crate::routing::GatewayAttempt;
            let attempt = retry_at_ms.map_or(GatewayAttempt::Answered, |retry_at_ms| {
                GatewayAttempt::RateLimited { retry_at_ms }
            });
            runner.note_gateway_attempt(session_ref, attempt);
        }
    }

    fn gateway_bad_gateway(
        &self,
        session_ref: &str,
        unreached: Option<crate::claude_code::gateway::Unreached>,
    ) {
        if let Some(session) = self.by_reference(session_ref) {
            session
                .state
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .unreached = unreached;
        }
    }

    fn login_lost(&self, session_ref: &str, lost: crate::runner::lost_login::LostLogin) {
        if let Some(session) = self.by_reference(session_ref) {
            session
                .state
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .lost_login = Some(lost);
        }
    }

    fn provider_refused_as_too_long(&self, session_ref: &str, message: &str) {
        if let Some(session) = self.by_reference(session_ref) {
            session
                .state
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .too_long = Some(message.to_owned());
        }
    }

    fn provider_media_answered(
        &self,
        session_ref: &str,
        status: u16,
        refusal: Option<(String, cortexkit_role_compaction::media::MediaOver)>,
    ) {
        if let Some(session) = self.by_reference(session_ref) {
            let over = refusal.as_ref().map(|(_, over)| over.clone());
            let refusal =
                refusal.map(
                    |(message, over)| crate::neutral::media_refusal::MediaRefusal {
                        status,
                        message,
                        over,
                    },
                );
            session
                .state
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .media_refusal = refusal;
            if let (Some(runner), Some(over)) = (self.runner(), over) {
                runner.media_refused(session_ref, over);
            }
        }
    }

    fn tool_use(&self, session_ref: &str, message: &str, tool_use: &str) {
        if let Some(session) = self.by_reference(session_ref) {
            session
                .tool_uses
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .entry(tool_use.to_owned())
                .or_default()
                .insert(message.to_owned());
            session
                .steps
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .number(message);
        }
    }

    fn tool_block(&self, session_ref: &str, message: &str, tool_use: &str, name: &str) {
        self.tool_use(session_ref, message, tool_use);
        if let Some(session) = self.by_reference(session_ref) {
            session
                .steps
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .structured
                .saw_block(message, tool_use, name);
        }
    }

    async fn hold_before_restart(&self, session_ref: &str) {
        if let Some(runner) = self.runner() {
            runner.hold_before_restart(session_ref).await;
        }
    }

    async fn finish_structured(&self, session_ref: &str, request: &Value) -> bool {
        self.hold_submit_request(session_ref, request).await
    }

    async fn committed_submits(
        &self,
        session_ref: &str,
        ids: &[&str],
    ) -> std::collections::BTreeSet<String> {
        self.committed_submit_ids(session_ref, ids).await
    }

    fn response_complete(&self, session_ref: &str, message: &str, blocks: usize) {
        let Some(session) = self.by_reference(session_ref) else {
            return;
        };
        let calls = {
            let mut steps = session.steps.lock().unwrap_or_else(|p| p.into_inner());
            steps.complete(message, blocks);
            steps.numbered.contains_key(message)
        };
        // An answer that made calls is stored as soon as Claude Code has written all of its
        // rows, while its calls run, so its calls' starts reach readers then.
        if calls {
            await_answer(&self.me, &session, message);
        }
    }

    /// Kept until the session's file has the answer, whose step facts take the count.
    fn response_usage(&self, session_ref: &str, message: &str, usage: &gateway::Usage) {
        let Some(session) = self.by_reference(session_ref) else {
            return;
        };
        {
            let mut kept = session.reasoning.lock().unwrap_or_else(|p| p.into_inner());
            kept.retain(|(seen, _)| seen != message);
            kept.push_back((message.to_owned(), usage.reasoning_tokens));
            while kept.len() > REASONING_KEPT {
                kept.pop_front();
            }
        }
        // A response that read or wrote the prompt cache dates it, at the lifetime the
        // gateway gave the request's markers: 1 hour on a `long` run, otherwise Claude
        // Code's own 5 minutes. That's the clock that proves `cache_expired`.
        let touched = usage.cache_read_input_tokens.unwrap_or(0) > 0
            || usage.cache_creation_input_tokens.unwrap_or(0) > 0;
        let Some(runner) = self.runner().filter(|_| touched) else {
            return;
        };
        let ttl = runner
            .request_cache(session_ref)
            .ok()
            .flatten()
            .and_then(|cache| cache.ttl);
        let Some(ttl_ms) = cache_ttl_ms(ttl) else {
            return;
        };
        runner.take_cache_report(
            session_ref,
            &json!({"kind": "cache_touch", "at": self.now_ms(),
                "ttl_ms": ttl_ms, "source": "response"}),
        );
    }

    fn forwarded(&self, session_ref: &str, generation: u64) {
        if let Some(runner) = self.runner() {
            runner.request_handed(session_ref, generation);
        }
    }

    /// Claude Code resends a request its gateway refused (a 400 it may retry despite
    /// `x-should-retry: false`): once a step of the same run goes out, that run no longer
    /// ends with the refusal.
    fn step_forwarded(&self, session_ref: &str, run_id: Option<&str>) {
        let Some(runner) = self.runner() else {
            return;
        };
        let run_id = match run_id {
            Some(run_id) => run_id.to_owned(),
            None => match runner.admitted_run(session_ref) {
                Ok(Some(run)) => run.run_id,
                _ => return,
            },
        };
        if let Err(error) = runner.step_forwarded(session_ref, &run_id) {
            tracing::warn!(target: "claude_code", session = %session_ref, run = %run_id, %error,
                "a forwarded step couldn't drop its run's earlier refusal");
        }
    }

    fn warm_policy(
        &self,
        session_ref: &str,
    ) -> Result<Option<cortexkit_role_llm_runner::cache::Cache>, NotRead> {
        let runner = self.runner().ok_or(NotRead)?;
        runner.request_cache(session_ref).map_err(|_| NotRead)
    }

    fn warmable(&self, session_ref: &str) -> Result<bool, NotRead> {
        let runner = self.runner().ok_or(NotRead)?;
        let session = runner.session(session_ref).map_err(|_| NotRead)?;
        Ok(session.is_some_and(|session| {
            session.harness == super::super::HARNESS && session.expired_at.is_none()
        }) && !runner.is_held(session_ref)
            && !runner.stopped_at_spending_limit(session_ref))
    }

    fn warm_held(&self, session_ref: &str) -> bool {
        self.runner().is_some_and(|runner| runner.held(session_ref))
    }

    async fn warm_spend(
        &self,
        session_ref: &str,
        choice: &crate::routing::Choice,
        provider: &str,
        model: &str,
        cached_tokens: Option<u64>,
    ) -> crate::runner::spend_check::WarmSpend {
        use crate::runner::spend_check::WarmSpend;
        match self.runner() {
            Some(runner) => {
                runner
                    .ask_warm_spend(session_ref, choice, provider, model, cached_tokens)
                    .await
            }
            None => WarmSpend::Unknown,
        }
    }

    fn warm_over(&self, session_ref: &str, hold: &crate::routing::PlacedHold) {
        if let Some(runner) = self.runner() {
            runner.give_back_warm_hold(session_ref, hold);
        }
    }

    async fn bill_warm(
        &self,
        session_ref: &str,
        report: Value,
        run_id: Option<&str>,
        admission_id: Option<&str>,
    ) {
        if let Some(runner) = self.runner() {
            runner.take_warm_report(session_ref, report, run_id, admission_id);
        }
    }

    fn warm_report(&self, session_ref: &str, report: Value) {
        if let Some(runner) = self.runner() {
            runner.take_cache_report(session_ref, &report);
        }
    }

    fn warm_run(&self, session_ref: &str) -> Result<Option<String>, NotRead> {
        let runner = self.runner().ok_or(NotRead)?;
        let run = runner.admitted_run(session_ref).map_err(|_| NotRead)?;
        Ok(run.map(|run| run.run_id))
    }

    fn warm_account_allowed(
        &self,
        session_ref: &str,
        model: &str,
        account: &str,
        credential: &str,
    ) -> bool {
        self.runner().is_some_and(|runner| {
            runner.may_use_gateway_account(
                session_ref,
                None,
                "anthropic",
                model,
                account,
                credential,
            )
        })
    }

    fn decision_in_force(&self, session_ref: &str) -> bool {
        self.runner()
            .is_none_or(|runner| runner.gateway_has_decision(session_ref))
    }

    fn discard_decision_grant(&self, session_ref: &str, account: &str, credential: &str) {
        if let Some(runner) = self.runner() {
            runner.discard_gateway_decision_grant(session_ref, account, credential);
        }
    }

    fn decision_login_refused(
        &self,
        session_ref: &str,
        sequence: u64,
        choice: &crate::routing::Choice,
        request_id: &str,
        status: u16,
    ) {
        if let Some(runner) = self.runner() {
            runner.discard_gateway_decision_grant(
                session_ref,
                &choice.account_id,
                &choice.credential_id,
            );
            if status == 401 {
                runner.report_gateway_signed_out(
                    session_ref,
                    sequence,
                    &choice.account_id,
                    &choice.credential_id,
                    Some(request_id),
                );
            }
        }
    }

    fn warm_dir(&self, session_ref: &str) -> Option<std::path::PathBuf> {
        match self
            .runner()?
            .recorded_content_locator(session_ref)
            .ok()??
        {
            crate::runner::store::harness_content::ContentLocator::ClaudeCode { file, .. } => {
                crate::runner::store::claude_paths::session_folder(&file)
            }
            _ => None,
        }
    }

    fn warm_root(&self) -> Option<std::path::PathBuf> {
        self.runner().map(|_| self.folder.join("sessions"))
    }

    async fn sent_causes(&self, session_ref: &str, system: &str, tools: &Value, view: Option<u64>) {
        if let Some(runner) = self.runner() {
            if let Some(version) =
                view.filter(|&version| runner.needs_view_ack(session_ref, version).unwrap_or(true))
            {
                if let Err(refusal) = runner
                    .record_request_render(session_ref, None, Some(version))
                    .await
                {
                    tracing::warn!(target: "claude_code", session = %session_ref, version,
                        code = %refusal.code, "could not record the rendered view");
                }
            }
            runner.remember_sent_request(session_ref, system, tools, view);
        }
    }

    fn model_step(
        &self,
        session_ref: &str,
        message: Option<&str>,
        model: &str,
        timing: crate::bridge::shim_v4::StepTiming,
        stopped_usage: Option<crate::payer::report::Usage>,
    ) {
        let Some(session) = self.by_reference(session_ref) else {
            return;
        };
        let mut kept = session
            .observed_steps
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        kept.push_back(ObservedStep {
            message: message.map(str::to_owned),
            model: model.to_owned(),
            timing,
            stopped_usage,
        });
        while kept.len() > REASONING_KEPT {
            kept.pop_front();
        }
    }

    /// Pass the frame on, in order, to the session's forwarder ([`forward_live`]),
    /// starting it with the session's first frame.
    fn live(&self, session_ref: &str, frame: gateway::LiveFrame) {
        let Some(session) = self.by_reference(session_ref) else {
            return;
        };
        // A response that ended cut short gives the waiter for its answer, if any, a time
        // to stop waiting from ([`store_when_written`]).
        if let gateway::LiveFrame::Ended { message, .. } = &frame {
            session
                .steps
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .ended
                .entry(message.clone())
                .or_insert_with(Instant::now);
        }
        let mut live = session.live.lock().unwrap_or_else(|p| p.into_inner());
        let forwarder = live.get_or_insert_with(|| {
            let (frames, taken) = tokio::sync::mpsc::unbounded_channel();
            tokio::spawn(forward_live(
                self.me.clone(),
                Arc::downgrade(&session),
                taken,
            ));
            frames
        });
        if forwarder.send(frame).is_err() {
            // The forwarder is gone: the next frame starts another.
            *live = None;
        }
    }

    /// Only while the session's plan names a compaction provider and this host renders
    /// compaction views ([`ClaudeCodeHost::compacts`]).
    async fn compacts(&self, session_ref: &str) -> bool {
        ClaudeCodeHost::compacts(self, session_ref)
    }

    async fn known_messages(
        &self,
        session_ref: &str,
        hashes: &[String],
    ) -> Result<Vec<Option<KnownMessage>>, String> {
        ClaudeCodeHost::known_messages(self, session_ref, hashes).await
    }

    async fn answer_check_seen(
        &self,
        session_ref: &str,
        run_id: &str,
        messages: &[Value],
        rendered: Option<&[Option<String>]>,
    ) -> Option<gateway::RequestReach> {
        let session = self.by_reference(session_ref)?;
        if !session
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .answer_check
        {
            return None;
        }
        if let Some(rendered) = rendered {
            return self
                .runner()?
                .answer_check_rendered(
                    session_ref,
                    run_id,
                    rendered.iter().rev().filter_map(Option::as_deref),
                )
                .ok()
                .flatten()
                .map(gateway::RequestReach::Known);
        }
        // Claude Code can write a request's newest message after it sent the request, so the
        // file is asked by the pass that takes in the reply.
        Some(gateway::RequestReach::Tail(
            crate::claude_code::journal::RequestTail::of(messages),
        ))
    }

    fn answer_check_reply(
        &self,
        session_ref: &str,
        run_id: &str,
        reply: &str,
        reach: gateway::RequestReach,
    ) {
        match reach {
            gateway::RequestReach::Known(users) => {
                if let Some(runner) = self.runner() {
                    runner.answer_check_reply(session_ref, run_id, reply, users);
                }
            }
            gateway::RequestReach::Tail(tail) => {
                if let Some(session) = self.by_reference(session_ref) {
                    session.note_request_tail(run_id, reply, tail);
                }
            }
        }
    }

    async fn moved_pieces(
        &self,
        session_ref: &str,
        hashes: &[String],
    ) -> Result<Vec<Option<Vec<usize>>>, String> {
        ClaudeCodeHost::moved_pieces(self, session_ref, hashes).await
    }

    /// The parts the session's signed floor leaves out as the runner plans them with no
    /// view (`Runner::floor_drops`), found in `sent` by the entry each message is and the
    /// part id of each of its blocks.
    async fn signed_floor(
        &self,
        session_ref: &str,
        sent: &Value,
    ) -> Result<std::collections::BTreeSet<String>, String> {
        let runner = self.runner().ok_or("the runner isn't attached")?;
        let drops = (runner.floor_drops(session_ref, None).await).map_err(|r| r.message)?;
        let messages = sent["messages"].as_array().map_or(&[][..], Vec::as_slice);
        if drops.is_empty() || messages.is_empty() {
            return Ok(Default::default());
        }
        let hashes: Vec<String> = messages
            .iter()
            .map(super::super::journal::message_hash)
            .collect();
        // What a floor covers is older than the request, so it is known once the history
        // can be read at all: it is asked again only while its file is busy.
        let started = std::time::Instant::now();
        let known = loop {
            let known = ClaudeCodeHost::known_messages(self, session_ref, &hashes).await?;
            if known.iter().any(Option::is_some) {
                break known;
            }
            if started.elapsed() >= gateway::NEWEST_WAIT {
                return Err("the session's history couldn't be read for its signed floor".into());
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        };
        let mut retired = std::collections::BTreeSet::new();
        for (message, known) in messages.iter().zip(known) {
            let Some((retire, ids)) = known.and_then(|k| Some((drops.get(&k.mid)?, k.parts)))
            else {
                continue;
            };
            let blocks = message["content"].as_array().into_iter().flatten();
            for (block, id) in blocks.zip(ids) {
                let seal = match block["type"].as_str() {
                    Some("thinking") => &block["signature"],
                    Some("redacted_thinking") => &block["data"],
                    _ => continue,
                };
                if let Some(seal) = seal
                    .as_str()
                    .filter(|_| id.is_some_and(|id| retire.contains(&id)))
                {
                    retired.insert(seal.to_owned());
                }
            }
        }
        Ok(retired)
    }

    async fn marker_messages(
        &self,
        session_ref: &str,
        marker: &WrittenMarker,
    ) -> Result<Vec<Vec<u8>>, String> {
        ClaudeCodeHost::marker_messages(self, session_ref, marker).await
    }

    async fn wrote_boundary(&self, session_ref: &str) -> bool {
        let Some(session) = self.by_reference(session_ref) else {
            return true;
        };
        // A file that can't be read can't show the session has no boundary.
        session
            .refreshed_journal()
            .await
            .map_or(true, |journal| journal.wrote_boundary())
    }

    async fn compaction_step(
        &self,
        session_ref: &str,
        at_ms: u64,
        thinking: crate::runner::ThinkingMode,
        account: Option<&str>,
    ) -> Result<Option<gateway::StepAnswer>, String> {
        ClaudeCodeHost::compaction_step(self, session_ref, at_ms, thinking, account).await
    }

    async fn apply_mid_run(
        &self,
        session_ref: &str,
        history: Option<&crate::neutral::session::HistoryChange>,
        cache_expired: bool,
        view_version: Option<u64>,
        entries: &[String],
    ) -> bool {
        match ClaudeCodeHost::apply_mid_run(
            self,
            session_ref,
            history,
            cache_expired,
            view_version,
            entries,
        )
        .await
        {
            Ok(applied) => applied,
            // The apply may have failed after its durable write. Planning the request
            // again renders whichever surface is durable, so the request never goes out on
            // a surface the store no longer holds.
            Err(refusal) => {
                tracing::warn!(target: "claude_code", session = %session_ref, code = %refusal.code,
                    error = %refusal.message, "a mid-run plan apply failed; the request is planned again from the surface in effect");
                true
            }
        }
    }

    async fn media_step_ask(&self, session_ref: &str, body: &Value) -> Value {
        match self.runner() {
            Some(runner) => runner.answer_media_step_wire(session_ref, body).await,
            None => json!({"media_outcome":"refused", "refused":"shim_unavailable"}),
        }
    }

    async fn media_notes(&self, session_ref: &str) -> Vec<crate::runner::media_limits::MediaNote> {
        match self.runner() {
            Some(runner) => runner.media_notes(session_ref).await,
            None => Vec::new(),
        }
    }

    async fn media_step_refused(
        &self,
        session_ref: &str,
        run_id: &str,
        detail: Option<&str>,
    ) -> bool {
        let Ok(limit) = crate::runner::media_limits::refused_limit(detail) else {
            return false;
        };
        let Some(runner) = self.runner() else {
            return false;
        };
        match runner.refuse_media_step(session_ref, run_id, limit) {
            Ok(true) => {
                // A different request may have been admitted while the old one
                // was held; do not interrupt that request's turn.
                if !matches!(runner.admitted_run(session_ref), Ok(None)) {
                    return true;
                }
                if let Some(session) = self.by_reference(session_ref) {
                    if let Err(error) = self.interrupt_media_run(&session, run_id).await {
                        tracing::warn!(target: "claude_code", session = %session_ref, ?error,
                            "the turn of a media-refused request couldn't be stopped");
                    }
                }
                true
            }
            Ok(false) => false,
            Err(error) => {
                tracing::warn!(target: "claude_code", session = %session_ref, error_message = %error.message,
                    "the media-refused request's run could not be ended");
                false
            }
        }
    }

    async fn render_failed(
        &self,
        session_ref: &str,
        view_version: u64,
        mid: &str,
        part: &str,
    ) -> bool {
        ClaudeCodeHost::render_failed(self, session_ref, view_version, mid, part).await
    }

    async fn compaction_refused(&self, session_ref: &str, code: &str, why: &str) {
        ClaudeCodeHost::compaction_refused(self, session_ref, code, why);
    }

    fn run_catalog(&self, session_ref: &str) -> crate::catalog_trust::Held {
        self.runner()
            .map_or(crate::catalog_trust::Held::Data(None), |runner| {
                runner.run_catalog(session_ref)
            })
    }

    async fn check_catalog(
        &self,
        held: &crate::catalog_trust::Held,
    ) -> Result<(), crate::catalog_trust::TrustRefusal> {
        self.catalog_trust.check(held).await
    }

    fn catalog_refused(&self, session_ref: &str, refusal: crate::catalog_trust::TrustRefusal) {
        if let Some(runner) = self.runner() {
            runner.refuse_step_for_catalog(session_ref, refusal);
        }
    }
}
