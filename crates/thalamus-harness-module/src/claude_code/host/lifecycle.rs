use super::bookkeeping::apply;
use super::*;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

/// Pause a test session's relaunch after its old process stopped.
#[cfg(test)]
pub(crate) static RELAUNCH_PAUSES: Mutex<std::collections::BTreeMap<String, Arc<DeliverPause>>> =
    Mutex::new(std::collections::BTreeMap::new());

impl ClaudeCodeHost {
    /// `session` is no longer hosted here: the MCP server stops serving it and stops the
    /// calls it still runs, and its record of the plan its calls ran on goes, so a later
    /// registration of the same Claude Code session starts on a lane of its own plan.
    pub(super) fn ended(&self, session: &Session) {
        if let Some(tools) = self
            .tools
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
        {
            tools.server.release(&session.id.to_string());
            tools
                .lane
                .ended(&session.reference, &session.id.to_string());
        }
    }

    /// Whether the Claude Code last launched for `session` is proven gone, so a new one may
    /// start: no launch was ever recorded, or an identity read finds no process with the
    /// recorded pid and start time. A failed read, or a record that can't be read, is not
    /// proof. Until proof comes this waits at most [`BARRIER_INLINE_WAIT`] and answers false;
    /// once the session has waited [`CLAUDE_CODE_BARRIER`] from its first ask, health is
    /// Degraded naming it, until a later ask finds the proof. Nothing here signals the
    /// earlier process: it is the module's or its supervisor's to stop.
    pub(super) async fn earlier_launch_gone(&self, session: &Session) -> bool {
        let health_key = format!("claude_code_barrier:{}", session.reference);
        let since = *session
            .barrier_since
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get_or_insert_with(Instant::now);
        let bound = *self.barrier_bound.lock().unwrap_or_else(|p| p.into_inner());
        let inline_until = Instant::now() + BARRIER_INLINE_WAIT;
        loop {
            let waiting = match process::earlier_launch(&session.folder) {
                Ok(None) => None,
                Ok(Some(earlier)) if thalamus_harness::process_identity::proven_gone(&earlier) => {
                    None
                }
                Ok(Some(earlier)) => Some(format!(
                    "Claude Code session {} waits for its earlier process {} (started {}) to be proven gone before it starts again",
                    session.reference, earlier.pid, earlier.start
                )),
                Err(error) => Some(format!(
                    "Claude Code session {} can't read its launch record, so its earlier process isn't proven gone: {error}",
                    session.reference
                )),
            };
            let Some(waiting) = waiting else {
                *session
                    .barrier_since
                    .lock()
                    .unwrap_or_else(|p| p.into_inner()) = None;
                if let Some(health) = self.health.get() {
                    health.host_for(
                        &health_key,
                        None,
                        crate::causes::HarnessCause::ProgramNotReady {
                            program: Some(crate::causes::Thing("claude-code")),
                        },
                    );
                }
                return true;
            };
            if since.elapsed() >= bound {
                if let Some(health) = self.health.get() {
                    health.host_for(
                        &health_key,
                        Some(waiting),
                        crate::causes::HarnessCause::ProgramNotReady {
                            program: Some(crate::causes::Thing("claude-code")),
                        },
                    );
                }
            }
            if Instant::now() >= inline_until {
                return false;
            }
            tokio::time::sleep(BARRIER_POLL).await;
        }
    }

    /// The version of the program `config` names, which has to be one this build knows. It
    /// is asked once, since only a restart changes the configuration.
    pub(super) async fn checked_version(
        &self,
        config: &crate::claude_code::Config,
    ) -> Result<&'static str, String> {
        self.version_checked
            .get_or_try_init(|| async {
                self.check_managed_settings()?;
                process::check_version(&config.executable, &self.folder.join("version-check")).await
            })
            .await
            .copied()
    }

    pub(super) fn check_managed_settings(&self) -> Result<(), String> {
        #[cfg(test)]
        if let Some(path) = self
            .managed_settings_path
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
        {
            return self.check_managed_settings_at(&path);
        }
        self.note_managed_settings(managed_settings::check_computer())
    }

    #[cfg(test)]
    pub(crate) fn set_managed_settings_path(&self, path: PathBuf) {
        *self
            .managed_settings_path
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = Some(path);
    }

    #[cfg(test)]
    pub(super) fn check_managed_settings_at(&self, path: &std::path::Path) -> Result<(), String> {
        self.note_managed_settings(managed_settings::check(path))
    }

    fn note_managed_settings(&self, result: Result<(), String>) -> Result<(), String> {
        if let Some(health) = self.health.get() {
            health.host_for(
                "claude-code-managed-policy",
                result.clone().err(),
                crate::causes::HarnessCause::CompanyForbids {
                    program: crate::causes::Thing("claude-code"),
                    rule: None,
                },
            );
        }
        result.map_err(|why| format!("host_policy_refused: {why}"))
    }

    /// Start `session`'s process unless one runs, answering the running process's start
    /// count. A process that exited is replaced, with `--resume` once Claude Code has
    /// written the session file, and only once the process launched before it is proven
    /// gone ([`Self::earlier_launch_gone`]); until then nothing starts and the answer is
    /// [`StartError::Held`].
    pub(super) async fn ensure_running(&self, session: &Arc<Session>) -> Result<u64, StartError> {
        self.ensure_running_for(session, None).await
    }

    pub(super) async fn ensure_running_for(
        &self,
        session: &Arc<Session>,
        interrupted_prompt: Option<&str>,
    ) -> Result<u64, StartError> {
        let _start = session.starting.lock().await;
        if self.closing.load(Ordering::SeqCst) || session.closed.load(Ordering::SeqCst) {
            return Err("the Claude Code session is closing".into());
        }
        #[cfg(test)]
        if PLAYED_PROCESSES
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains(&session.reference)
        {
            let mut state = session.state.lock().unwrap_or_else(|p| p.into_inner());
            if !state.alive {
                state.generation += 1;
                state.alive = true;
            }
            return Ok(state.generation);
        }
        if let Some(live) = session.running() {
            if !self.needs_new_tools(session) {
                return Ok(live.generation);
            }
            // Claude Code takes changed tools by asking for its tools again, or when it
            // starts: a process that doesn't offer the tools it must (a change applied
            // between runs that it didn't ask for, or that its first request showed it
            // hadn't taken) stops and starts again with `--resume`, on those tools, before
            // the next prompt is written.
            tracing::info!(target: "claude_code", session = %session.reference,
                "the session's process doesn't offer the plan's tools; Claude Code is started again on them");
            Self::stop_process(session).await;
            #[cfg(test)]
            {
                let pause = RELAUNCH_PAUSES.lock().unwrap().remove(&session.reference);
                if let Some(pause) = pause {
                    pause.reached.add_permits(1);
                    let _ = pause.go.acquire().await;
                }
            }
        }
        if !self.earlier_launch_gone(session).await {
            return Err(StartError::Held);
        }
        self.check_managed_settings()?;
        let gateway = self
            .gateway
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
            .ok_or("the gateway isn't running")?;
        let tools = self
            .tools
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
            .ok_or("the MCP server isn't running")?;
        if let Some(problem) = self.plugin_problem() {
            return Err(LaunchPrerequisite::Configuration.start_error(problem));
        }
        let host: Arc<dyn Host> = self.me.upgrade().ok_or("the host is shutting down")?;
        let plugin = self
            .plugin()
            .map_err(|why| LaunchPrerequisite::Configuration.start_error(why))?;
        let program = self.program().await?;
        process::prepare_folder(&session.folder)
            .map_err(|why| LaunchPrerequisite::Configuration.start_error(why.to_string()))?;
        let runner = self.runner().ok_or("the runner isn't attached")?;
        // The plan's system text and tools, as the runner froze them for the session.
        let surface = runner
            .surface_on_record(&session.reference)
            .map_err(|refusal| refusal.message)?;
        // The tools the process starts on: a plan change's being put on it, else the
        // plan in effect's.
        let installing = session
            .installing
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let tools_offered = start_tools(installing.as_ref(), &surface);
        #[cfg(test)]
        if installing.is_some()
            && FAILED_RELAUNCHES
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .contains(&session.reference)
        {
            return Err("the test failed this start of Claude Code".into());
        }
        // The session's owner as the runner records it (the module that adopted a head,
        // once one did), which the roots file declares.
        let record = runner
            .session(&session.reference)
            .map_err(|refusal| refusal.message)?
            .ok_or("the runner holds no record of the session")?;
        let owner = super::billing::owner_principal(&record.owner.principal)?;
        // The earlier-process and version checks above can outlast the start of shutdown.
        if self.closing.load(Ordering::SeqCst) || session.closed.load(Ordering::SeqCst) {
            return Err("the Claude Code session is closing".into());
        }
        // The launch's MCP token and secret are registered before Claude Code starts, so its
        // first tool listing and model request find them. Its calls run in a lane of the
        // tools this process is started with. Requests carrying an earlier launch's secret
        // are refused from now on.
        let claude_session = session.id.to_string();
        let registration = register_launch(
            session,
            &tools.server,
            tools.lane.session(
                &session.reference,
                &claude_session,
                host,
                &plan_id(&tools_offered),
                Arc::new(SessionKeys {
                    session: Arc::downgrade(session),
                    host: self.me.clone(),
                }),
            ),
        );
        let spec = Spec {
            executable: program.path,
            folder: session.folder.clone(),
            project: session.project.clone(),
            session: session.id,
            // Restart checked the transcript before asking to resume. A second failed
            // look must not turn that restart into a fresh Claude Code session.
            resume: interrupted_prompt.is_some() || session.file.exists(),
            resume_interrupted_turn: interrupted_prompt.is_some(),
            model: session.model.clone(),
            // Only the gateway applies a run's final-text instruction. The native
            // process retains the plan text it can carry across runs and resume.
            system: record.launch.bootstrap.system.clone().unwrap_or_default(),
            mcp_config: super::mcp::config_for(&tools.url, &registration.token),
            allowed_tools: vec![super::tool_names::SERVER_RULE.to_owned()],
            plugin,
            gateway,
            launch_secret: registration.secret.expose().to_owned(),
        };
        *session.launched.lock().unwrap_or_else(|p| p.into_inner()) = Some(LaunchedPlan {
            system: spec.system.clone(),
            tools: tools_offered.clone(),
            version: program.version.as_str().into(),
        });
        if spec.resume_interrupted_turn {
            self.select_resumed(session);
        }
        let started = match self.declare_then_start(session, &owner, &record.session, || {
            // The first request can arrive before stdout is attached or the journal
            // has the continuation. Set the bit before spawning the child. The merge
            // stays expected until a request carries it, even across a later ordinary
            // launch: a resumed process that ends before its first request leaves the
            // resume row for the next process to merge.
            if spec.resume && spec.resume_interrupted_turn {
                session
                    .resume_merges
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .expected = true;
                session
                    .resume_continuations
                    .fetch_or(RESUME_CONTINUATION_PROCESS, Ordering::Release);
            } else {
                session
                    .resume_continuations
                    .fetch_and(!RESUME_CONTINUATION_PROCESS, Ordering::Release);
            }
            process::start(&spec)
        }) {
            Ok(started) => started,
            Err(error) => {
                session
                    .resume_continuations
                    .fetch_and(!RESUME_CONTINUATION_PROCESS, Ordering::Release);
                tools.server.revoke(&claude_session, &registration.token);
                if let Some(pin) = program.pin {
                    // The start can fail after the process was made.
                    tokio::spawn(crate::harness_programs::release_when_gone(
                        pin,
                        session.folder.clone(),
                    ));
                }
                return Err(error.into());
            }
        };
        // A process started on a change's tools lists them from its start.
        if let Some(change) = session
            .installing
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_mut()
        {
            change.relaunch = false;
            #[cfg(test)]
            {
                change.stale = false;
            }
        }
        let generation = install_for(
            session,
            (started, program.pin),
            tools.server.clone(),
            registration,
            self.me.clone(),
            interrupted_prompt,
        );
        tracing::info!(target: "claude_code", session = %session.reference, id = %session.id, resume = spec.resume, generation, version = %program.version, "started Claude Code");
        Ok(generation)
    }

    /// Whether `session`'s running process, with no turn running, doesn't offer the tools
    /// it must: those of a plan change the host puts on it, when the process didn't take
    /// them, else the plan in effect's ([`Host::applies_between_runs`]).
    pub(super) fn needs_new_tools(&self, session: &Session) -> bool {
        if session.state.lock().unwrap_or_else(|p| p.into_inner()).busy {
            return false;
        }
        let Some(launched) = session
            .launched
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
        else {
            return false;
        };
        if let Some(change) = session
            .installing
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
        {
            return change.relaunch || change.tools != launched.tools;
        }
        let Some(runner) = self.runner() else {
            return false;
        };
        runner
            .surface_on_record(&session.reference)
            .is_ok_and(|surface| surface["tools"] != launched.tools)
    }

    /// Stop `session`'s process: close its input, which ends a headless Claude Code, then
    /// signal its own process politely and at last by force. A write blocked on a process that
    /// stopped reading holds the input, and gives it back only once the process is gone,
    /// so then the signals go out at once, without waiting for the writer.
    pub(super) async fn stop_process(session: &Session) {
        Self::stop_generation(session, None).await;
    }

    /// [`Self::stop_process`], only while the running process is the one started
    /// `only`-th, when that is given.
    pub(super) async fn stop_generation(session: &Session, only: Option<u64>) {
        let Some(live) = ({
            let mut process = session.process.lock().unwrap_or_else(|p| p.into_inner());
            if only.is_some_and(|generation| {
                process
                    .as_ref()
                    .is_none_or(|live| live.generation != generation)
            }) {
                None
            } else {
                process.take()
            }
        }) else {
            return;
        };
        {
            let mut state = session.state.lock().unwrap_or_else(|p| p.into_inner());
            if state.generation == live.generation {
                state.stop_requested = true;
            }
        }
        Self::stop_owned(session, live).await;
    }

    #[cfg(windows)]
    async fn stop_owned(session: &Session, live: Arc<Live>) {
        let input = live.clone();
        let stopped = live.owned.stop(move || {
            // If a writer is blocked, continue the job's stop without waiting for it.
            if let Ok(mut stdin) = input.stdin.try_lock() {
                stdin.take();
            }
        });
        if let Err(error) = stopped.await {
            tracing::warn!(target: "claude_code", session = %session.reference, %error, "Claude Code's job did not stop cleanly");
        }
    }

    #[cfg(unix)]
    async fn stop_owned(session: &Session, live: Arc<Live>) {
        let closed = match live.stdin.try_lock() {
            Ok(mut stdin) => {
                stdin.take();
                true
            }
            Err(_) => false,
        };
        let mut exited = live.exited.clone();
        let mut signals = vec![Some(libc::SIGTERM), Some(libc::SIGKILL)];
        if closed {
            signals.insert(0, None);
        }
        // Claude Code shares the module's process group, so it is signalled by its own pid
        // alone. Whatever it started is listed before each signal and left running: it ends
        // with the daemon's containment, never with a signal from here.
        let mut report = process::StopReport::new(&session.folder, live.owned.identity().pid);
        for signal in signals {
            if let Some(signal) = signal {
                let phase = if signal == libc::SIGTERM {
                    "before_sigterm"
                } else {
                    "before_sigkill"
                };
                let children = report.record(live.owned.identity(), phase);
                if !children.is_empty() {
                    tracing::warn!(target: "claude_code", session = %session.reference, pid = live.owned.identity().pid, ?children, "Claude Code started processes its stop leaves running; they are reported, never signalled");
                }
                let _ =
                    thalamus_harness::process_identity::signal_owned_process(&live.owned, signal);
            }
            let gone = tokio::time::timeout(process::STOP_GRACE, exited.wait_for(|done| *done));
            if gone.await.is_ok() {
                return;
            }
        }
        tracing::warn!(target: "claude_code", session = %session.reference, "Claude Code didn't exit after SIGKILL");
    }

    /// `session`'s process started `generation`-th exited ([`State::exited`]). A steer it
    /// never took in (still `queued` in its `command_lifecycle`) ends with it, and its
    /// hand-over is settled `outcome_unknown` at once, not left handed over until a module
    /// restart sweeps it. It is unknown rather than not sent: Claude Code had read it into
    /// its input queue, and its session file records the message's enqueue
    /// (`queue-operation`), so it can't be told from here that none of it reached Claude
    /// Code's own records. Nothing is sent again.
    pub(super) fn exited(&self, session: &Session, generation: u64) {
        let mut untaken = Vec::new();
        session.mark(|state| untaken = state.exited(generation));
        if untaken.is_empty() {
            return;
        }
        let Ok(mut ledger) = self.ledger.lock() else {
            return;
        };
        let receipts = match ledger.handed_session_receipts(&session.handle()) {
            Ok(receipts) => receipts,
            Err(error) => {
                tracing::warn!(target: "claude_code", session = %session.reference, %error,
                    "the receipts of steers an exited Claude Code never took in couldn't be read");
                return;
            }
        };
        for receipt in receipts
            .into_iter()
            .filter(|receipt| untaken.contains(&delivery_uuid(&receipt.request.delivery_id)))
        {
            let id = &receipt.request.delivery_id;
            if let Err(error) = ledger.transition(id, ReceiptState::OutcomeUnknown, crate::now()) {
                tracing::warn!(target: "claude_code", session = %session.reference, delivery = %id.0, %error,
                    "a steer an exited Claude Code never took in couldn't be settled outcome_unknown");
            }
        }
    }

    /// Interrupt the running turn or remember the stop until the handed prompt opens
    /// its turn. Stop the turn's tool calls as well.
    pub(super) async fn interrupt_session(
        &self,
        session: &Arc<Session>,
    ) -> Result<(), InterruptError> {
        let turn = {
            let mut state = session.state.lock().unwrap_or_else(|p| p.into_inner());
            if state.alive && state.busy {
                Some((state.generation, state.turns))
            } else {
                if state.alive
                    && state.prompts.values().any(|prompt| {
                        prompt.generation == state.generation && prompt.ending.is_none()
                    })
                {
                    state.interrupt_pending = true;
                }
                None
            }
        };
        let interrupted = if let Some((generation, turn)) = turn {
            self.interrupt_turn(session, generation, turn).await
        } else {
            Ok(())
        };
        // The run's tool calls stop with it. Each runs in the module apart from the MCP
        // request that asked for it, so Claude Code dropping that request stops none.
        self.stop_calls(session).await;
        interrupted
    }

    /// Abort a held model request only while its admission still belongs to this
    /// process turn. A later turn clears the slot before it admits a request.
    pub(super) async fn interrupt_media_run(
        &self,
        session: &Arc<Session>,
        run_id: &str,
    ) -> Result<(), InterruptError> {
        let (generation, turn) = {
            let state = session.state.lock().unwrap_or_else(|p| p.into_inner());
            if !state.alive || !state.busy || !state.provider_400.is_for(run_id) {
                return Ok(());
            }
            (state.generation, state.turns)
        };
        self.interrupt_turn(session, generation, turn).await
    }

    async fn interrupt_turn(
        &self,
        session: &Arc<Session>,
        generation: u64,
        turn: u64,
    ) -> Result<(), InterruptError> {
        {
            let mut state = session.state.lock().unwrap_or_else(|p| p.into_inner());
            if !state.alive || !state.busy || state.generation != generation || state.turns != turn
            {
                return Ok(());
            }
            state.interrupt_requested = true;
        }
        let request = format!("interrupt-{}", uuid::Uuid::new_v4());
        tracing::info!(target: "claude_code", session = %session.reference, %request, "interrupting the running turn");
        match self
            .write_in_generation(session, &stream::interrupt_line(&request), Some(generation))
            .await
        {
            // A process that stopped reading its input is stopped instead, which ends
            // its turn as interrupted all the same.
            Ok(()) | Err(WriteError::Stuck) => Ok(()),
            Err(_) => Err(InterruptError::TransportUnavailable),
        }
    }

    /// Write `line` to `session`'s running process. A write that doesn't finish within
    /// [`WRITE_GRACE`], waiting for an earlier write included, belongs to a process that
    /// stopped reading its input: that process is stopped, since a half-written line
    /// would garble the next one, and its exit ends the turn it ran and every prompt it
    /// held.
    pub(super) async fn write(&self, session: &Arc<Session>, line: &str) -> Result<(), WriteError> {
        self.write_in_generation(session, line, None).await
    }

    async fn write_in_generation(
        &self,
        session: &Arc<Session>,
        line: &str,
        generation: Option<u64>,
    ) -> Result<(), WriteError> {
        if self.closing.load(Ordering::SeqCst) || session.closed.load(Ordering::SeqCst) {
            return Err(WriteError::NotRunning);
        }
        #[cfg(test)]
        if PLAYED_PROCESSES
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains(&session.reference)
        {
            // Played processes have no pipe: their test supplies the host's input and
            // output instead of running a child. Missing stdin is not their outcome.
            return Ok(());
        }
        let live = session
            .running()
            .filter(|live| generation.is_none_or(|at| live.generation == at))
            .ok_or(WriteError::NotRunning)?;
        let written = tokio::time::timeout(WRITE_GRACE, async {
            let mut stdin = live.stdin.lock().await;
            if self.closing.load(Ordering::SeqCst) || session.closed.load(Ordering::SeqCst) {
                return Err(WriteError::NotRunning);
            }
            let pipe = stdin.as_mut().ok_or(WriteError::NotRunning)?;
            write_line(pipe, line).await.map_err(|error| {
                // A pipe that failed once may have taken part of the line.
                stdin.take();
                WriteError::Failed(error)
            })
        })
        .await;
        match written {
            Ok(written) => written,
            Err(_) => {
                tracing::warn!(target: "claude_code", session = %session.reference, generation = live.generation,
                    "Claude Code stopped reading its input; stopping it");
                let session = session.clone();
                tokio::spawn(async move {
                    Self::stop_generation(&session, Some(live.generation)).await;
                });
                Err(WriteError::Stuck)
            }
        }
    }
}

/// Why a line didn't reach a session's process.
#[derive(Debug)]
pub(super) enum WriteError {
    /// No process runs, or its input was closed.
    NotRunning,
    /// The pipe refused the line: the process is going away.
    Failed(String),
    /// The process stopped reading its input, and is being stopped.
    Stuck,
}

impl std::fmt::Display for WriteError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotRunning => f.write_str("Claude Code isn't running"),
            Self::Failed(error) => f.write_str(error),
            Self::Stuck => f.write_str("Claude Code stopped reading its input"),
        }
    }
}

async fn write_line(stdin: &mut process::ChildStdin, line: &str) -> Result<(), String> {
    stdin
        .write_all(format!("{line}\n").as_bytes())
        .await
        .map_err(|error| format!("writing to Claude Code: {error}"))?;
    stdin
        .flush()
        .await
        .map_err(|error| format!("writing to Claude Code: {error}"))
}

/// What one launch of a session's process registered before the process started: the
/// secret its model requests carry to the gateway, and the token its MCP connection
/// carries. Exactly these are withdrawn when that process exits ([`wait_for_exit`]).
pub(super) struct Registration {
    pub(super) secret: super::gateway::LaunchSecret,
    pub(super) token: String,
}

/// Register a launch of `session` before its process starts: admit it on the MCP `server`
/// with its plan `tools`, and set the secret the gateway takes its requests by. Both
/// replace what an earlier launch registered.
pub(super) fn register_launch(
    session: &Session,
    server: &super::mcp::Server,
    tools: Arc<dyn super::mcp::PlanTools>,
) -> Registration {
    let token = server.admit(&session.id.to_string(), tools);
    let secret = super::gateway::LaunchSecret::generate();
    *session
        .launch_secret
        .lock()
        .unwrap_or_else(|p| p.into_inner()) = Some(secret.clone());
    Registration { secret, token }
}

/// Take a started process on as `session`'s running one: follow its stdout, reap it when
/// it exits, and answer its start count. `registration` is what its launch registered.
#[cfg(test)]
pub(super) fn install(
    session: &Arc<Session>,
    started: process::Started,
    tools: Arc<super::mcp::Server>,
    registration: Registration,
    host: Weak<ClaudeCodeHost>,
) -> u64 {
    install_for(session, (started, None), tools, registration, host, None)
}

fn install_for(
    session: &Arc<Session>,
    (started, pin): (process::Started, Option<crate::harness_install::VersionPin>),
    tools: Arc<super::mcp::Server>,
    registration: Registration,
    host: Weak<ClaudeCodeHost>,
    interrupted_prompt: Option<&str>,
) -> u64 {
    let generation = {
        let mut state = session.state.lock().unwrap_or_else(|p| p.into_inner());
        state.generation += 1;
        state.alive = true;
        state.busy = interrupted_prompt.is_some();
        state.interrupt_pending = false;
        state.interrupt_requested = false;
        state.stop_requested = false;
        state.gateway_seen = false;
        state.policy_refusal = None;
        if let Some(prompt) = interrupted_prompt {
            let generation = state.generation;
            state.register(prompt.to_owned(), generation);
            // The original prompt already landed. Claude Code resumes the turn with a
            // continuation row of its own (`journal::restart_continuation`), and the new
            // process reports that row's UUID as the turn's input, not the original
            // prompt's. Marked started here, the original prompt is settled by the turn's
            // result instead of waiting in the input queue.
            state
                .prompts
                .get_mut(prompt)
                .expect("registered prompt")
                .progress = Progress::Started;
        }
        state.generation
    };
    let (exited_tx, exited) = tokio::sync::watch::channel(false);
    #[cfg(windows)]
    let owned = started.child.clone();
    let stdout = tokio::spawn(read_events(
        Arc::downgrade(session),
        started.stdout,
        generation,
        host.clone(),
    ));
    tokio::spawn(wait_for_exit(
        (Arc::downgrade(session), session.folder.clone(), host),
        (started.child, stdout, pin),
        generation,
        exited_tx,
        tools,
        registration,
    ));
    *session.process.lock().unwrap_or_else(|p| p.into_inner()) = Some(Arc::new(Live {
        stdin: tokio::sync::Mutex::new(Some(started.stdin)),
        #[cfg(unix)]
        owned: started.process,
        #[cfg(windows)]
        owned,
        exited,
        generation,
    }));
    generation
}

/// Follow a process's stdout: turns opening and closing, and each prompt's progress.
async fn read_events(
    session: Weak<Session>,
    stdout: process::ChildStdout,
    generation: u64,
    host: Weak<ClaudeCodeHost>,
) {
    #[cfg(all(test, unix))]
    {
        let pause = session
            .upgrade()
            .and_then(|session| PAUSED_STDOUT.lock().unwrap().remove(&session.id));
        if let Some(pause) = pause {
            let _ = pause.await;
        }
    }
    let mut lines = tokio::io::BufReader::new(stdout).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        let Some(session) = session.upgrade() else {
            return;
        };
        let Some((event, retry)) = stream::record(&line) else {
            continue;
        };
        let (current, bypassed) = {
            let state = session.state.lock().unwrap_or_else(|p| p.into_inner());
            let current = state.generation == generation;
            // A replacement prompt can reset gateway observation before the old turn
            // reports its stop. A requested abort is not model output.
            let stopped = state.interrupt_requested
                && matches!(event, Event::TurnEnded(TurnEnding::Interrupted));
            let bypassed = current
                && !state.gateway_seen
                && !stopped
                && (matches!(event, Event::Message)
                    && serde_json::from_str::<Value>(&line)
                        .is_ok_and(|value| value["type"] == "assistant")
                    || matches!(event, Event::TurnEnded(_))
                        && serde_json::from_str::<Value>(&line)
                            .is_ok_and(|value| value.get("local_command").is_none()));
            (current && state.alive, bypassed)
        };
        if current {
            if let (Some(retry), Some(runner)) = (retry, host.upgrade().and_then(|h| h.runner())) {
                runner.observe_retry(&session.reference, retry);
            }
        }
        if bypassed {
            if let Some(host) = host.upgrade().filter(|host| host.observes_gateway()) {
                host.policy_refused(
                    &session,
                    "Claude Code produced output without a gateway request",
                );
                ClaudeCodeHost::stop_process(&session).await;
            }
        }
        tracing::debug!(target: "claude_code", session = %session.reference, ?event, "Claude Code event");
        let mut interrupt = None;
        session.mark(|state| {
            if matches!(event, Event::TurnStarted)
                && state.generation == generation
                && state.alive
                && std::mem::take(&mut state.interrupt_pending)
            {
                interrupt = Some(state.turns);
            }
            apply(state, generation, event);
        });
        if let Some(turn) = interrupt {
            if let Some(host) = host.upgrade() {
                if let Err(error) = host.interrupt_turn(&session, generation, turn).await {
                    tracing::debug!(target: "claude_code", session = %session.reference, ?error, "couldn't interrupt the opening turn");
                }
            }
        }
    }
}

/// Reap the process before waiting for stdout, so a stop never waits for the reader.
/// A buffered result can still finish its run once the runner stores the journal rows.
async fn wait_for_exit(
    (session, folder, host): (Weak<Session>, PathBuf, Weak<ClaudeCodeHost>),
    (child, mut stdout, pin): (
        process::Child,
        tokio::task::JoinHandle<()>,
        Option<crate::harness_install::VersionPin>,
    ),
    generation: u64,
    exited: tokio::sync::watch::Sender<bool>,
    tools: Arc<super::mcp::Server>,
    registration: Registration,
) {
    #[cfg(unix)]
    let mut child = child;
    let status = child.wait().await;
    if let Some(pin) = pin {
        match &status {
            // Reaped, so no process runs from the pinned copy any more.
            Ok(_) => drop(pin),
            Err(_) => {
                tokio::spawn(crate::harness_programs::release_when_gone(pin, folder));
            }
        }
    }
    let _ = exited.send(true);
    let Some(session) = session.upgrade() else {
        return;
    };
    #[cfg(test)]
    held_teardown(session.id).await;
    // The process's MCP token and its secret go with it, unless a newer launch already
    // registered its own in their place. Only these exact ones are withdrawn: a launch
    // registers before its process starts, which may be before this exit is seen here,
    // while the start count still names this process. The calls it started run on: a
    // process started again for the session (`--resume`) asks for them by their keys, and
    // is answered from their records.
    tools.revoke(&session.id.to_string(), &registration.token);
    {
        let mut secret = session
            .launch_secret
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if secret
            .as_ref()
            .is_some_and(|secret| secret.is(&registration.secret))
        {
            *secret = None;
        }
    }
    match status {
        Ok(status) if status.success() => {
            tracing::info!(target: "claude_code", session = %session.reference, %status, generation, reason = "process_exited", "Claude Code exited");
        }
        Ok(status) => {
            tracing::warn!(target: "claude_code", session = %session.reference, %status, generation, reason = "process_exit_failed", "Claude Code exited");
        }
        Err(_) => {
            tracing::warn!(target: "claude_code", session = %session.reference, generation, reason = "process_wait_failed", "Claude Code exit status unavailable");
        }
    }
    let unexpected = || {
        let state = session.state.lock().unwrap_or_else(|p| p.into_inner());
        state.generation == generation
            && !state.stop_requested
            && !session.closed.load(Ordering::SeqCst)
    };
    if unexpected() {
        // The result can still be in the pipe, and accepting it is not enough: the
        // runner commits the ending only once journal intake has stored its rows.
        // A descendant can keep the pipe open after Claude Code has exited.
        let intake = async {
            let _ = (&mut stdout).await;
            if let Some(owner) = host.upgrade().filter(|_| unexpected()) {
                session.mark(|_| {});
                owner.sync(&session).await;
            }
        };
        if tokio::time::timeout(Duration::from_secs(2), intake)
            .await
            .is_err()
        {
            stdout.abort();
        }
    }
    let unseen = {
        let state = session.state.lock().unwrap_or_else(|p| p.into_inner());
        state.generation == generation && !state.gateway_seen
    };
    if unseen && !session.closed.load(Ordering::SeqCst) {
        if let Some(host) = host.upgrade().filter(|host| host.observes_gateway()) {
            host.policy_refused(
                &session,
                "process_exited_before_gateway: no gateway request",
            );
        }
    }
    if let Some(owner) = host
        .upgrade()
        .filter(|owner| !owner.closing.load(Ordering::SeqCst))
    {
        // An intentional stop leaves the host's ending for the runner to observe.
        // Only a process lost unexpectedly needs its active runs parked for restart.
        if unexpected() {
            if let Some(runner) = owner.runner.get().and_then(Weak::upgrade) {
                if let Err(error) = runner
                    .seal_session_restart_if(&session.reference, "host_exited", || {
                        unexpected() && !owner.closing.load(Ordering::SeqCst)
                    })
                    .await
                {
                    tracing::warn!(target: "claude_code", session = %session.reference, %error, "could not record the cut turn");
                }
            }
        }
    }
    match host.upgrade() {
        Some(host) => host.exited(&session, generation),
        None => session.mark(|state| {
            state.exited(generation);
        }),
    }
}

/// A test can leave a child's result in the pipe until its exit has been reaped.
#[cfg(all(test, unix))]
pub(super) static PAUSED_STDOUT: Mutex<
    std::collections::BTreeMap<uuid::Uuid, tokio::sync::oneshot::Receiver<()>>,
> = Mutex::new(std::collections::BTreeMap::new());

/// For tests: the sessions whose processes' exits wait, once published, before what their
/// launch registered is withdrawn, until the test adds a permit ([`held_teardown`]).
#[cfg(test)]
pub(super) static HELD_TEARDOWNS: Mutex<
    std::collections::BTreeMap<uuid::Uuid, Arc<tokio::sync::Semaphore>>,
> = Mutex::new(std::collections::BTreeMap::new());

/// For tests: wait while [`HELD_TEARDOWNS`] holds `session`'s exits.
#[cfg(test)]
async fn held_teardown(session: uuid::Uuid) {
    let hold = HELD_TEARDOWNS
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .get(&session)
        .cloned();
    if let Some(hold) = hold {
        let _ = hold.acquire().await;
    }
}
