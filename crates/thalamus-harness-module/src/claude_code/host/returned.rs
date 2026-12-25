//! A chat that comes back from the backup, before anything of it runs here: its place on this
//! computer, what its session file holds, and its declaration to the reader of its usage.

use super::*;
use crate::agent_data::receive;

/// The session file and Claude Code's session id that the record names.
fn recorded_file(session: &SessionRecord) -> Result<(&PathBuf, &str), (String, String)> {
    match &session.content {
        Some(ContentLocator::ClaudeCode { file, session }) => Ok((file, session)),
        _ => Err((
            "agent_stream_no_session_record".into(),
            "the record names no Claude Code session file".into(),
        )),
    }
}

impl ClaudeCodeHost {
    /// The session `launch` starts, with nothing of it running: Claude Code's session `id`,
    /// which works in the first of `places`, and has its folder and file at the others.
    pub(super) fn session_of(
        &self,
        launch: &Launch,
        id: uuid::Uuid,
        model: String,
        (project, folder, file): (PathBuf, PathBuf, PathBuf),
    ) -> Result<Session, Value> {
        // The host-text rules the runner recorded the session with when it was created,
        // so a deploy never changes what an existing session's requests and reads hold.
        let rules = launch.host_text_rules.unwrap_or(0);
        // The messages of the file that a restart or a stop left behind.
        let left_out = self
            .runner()
            .map_or(Ok(Default::default()), |runner| {
                runner.excluded_host_messages(&launch.session_ref)
            })
            .map_err(|_| {
                refusal(
                    "restart_history_unavailable",
                    "the session's left-out messages could not be read",
                )
            })?;
        let resume_continuations = if left_out.is_empty() {
            0
        } else {
            RESUME_CONTINUATION_HISTORY
        };
        Ok(Session {
            reference: launch.session_ref.clone(),
            id,
            project,
            model,
            folder,
            file: file.clone(),
            launch_secret: Mutex::new(None),
            state: Mutex::new(State::default()),
            process: Mutex::new(None),
            starting: tokio::sync::Mutex::new(()),
            // Every read of the file notes where the runner's hand-outs of plan tool calls
            // stood just before it, whichever reader makes it.
            journal: Arc::new(tokio::sync::Mutex::new(
                Journal::for_session(&file, rules)
                    .recognizing_restart_continuations(
                        self.runner()
                            .is_some_and(|runner| runner.resume_after_restart()),
                    )
                    .leaving_out(left_out)
                    .noting_reads(self.read_marks()),
            )),
            handed: Mutex::new(None),
            syncing: tokio::sync::Mutex::new(()),
            wake: tokio::sync::Notify::new(),
            closed: AtomicBool::new(false),
            barrier_since: Mutex::new(None),
            tool_uses: Mutex::default(),
            reasoning: Mutex::default(),
            observed_steps: Mutex::default(),
            live: Mutex::default(),
            launched: Mutex::default(),
            installing: Mutex::default(),
            selection: Mutex::default(),
            steps: Mutex::default(),
            image_notes: crate::claude_code::journal::image_note::Notes::for_session(&file, rules),
            continuations_out: crate::claude_code::journal::held_continuation::applies(rules),
            resume_continuations: AtomicU8::new(resume_continuations),
            resume_merges: Default::default(),
        })
    }

    /// Where the session file of `session` belongs on this computer.
    pub(super) fn returned_place(
        &self,
        reference: &str,
        session: &SessionRecord,
        project: &std::path::Path,
    ) -> Result<ChatPlace, (String, String)> {
        let (file, native) = recorded_file(session)?;
        let file = receive::journal::returned(
            self,
            receive::Kind::ClaudeCode,
            (reference, native),
            file,
            (&session.project_root, project),
        )
        .map_err(receive::named)?;
        Ok(ChatPlace {
            content: ContentLocator::ClaudeCode {
                file,
                session: native.to_owned(),
            },
            private_host_paths: session.launch.private_host_paths.clone(),
        })
    }

    /// Take in what the session file holds beyond the runner's index. The file is read as an open session's is, by a session that isn't installed.
    pub(super) async fn take_in_file(
        &self,
        runner: &Runner,
        session: &SessionRecord,
    ) -> Result<(), crate::Error> {
        let (file, native) = recorded_file(session).map_err(|(_, why)| why)?;
        let id = native.parse::<uuid::Uuid>()?;
        let model = session.launch.model.as_ref();
        let places = (
            PathBuf::from(&session.project_root),
            self.folder.join("sessions").join(id.to_string()),
            file.clone(),
        );
        let read = self
            .session_of(
                &session.launch,
                id,
                model.map(|model| model.id.clone()).unwrap_or_default(),
                places,
            )
            .map_err(|refused| refused["message"].to_string())?;
        let read = Arc::new(read);
        self.sync(&read).await;
        let whole = {
            let state = read.state.lock().unwrap_or_else(|p| p.into_inner());
            state.last_pass.is_some() && !state.stuck
        };
        read.closed.store(true, Ordering::SeqCst);
        if whole {
            return Ok(());
        }
        // Nobody reads the file again until the next try, so the refusal of the session's
        // steps would stay.
        self.release(runner, &read);
        Err("the session file's messages couldn't all be taken in".into())
    }

    /// Declare the session's folder to the reader of its usage, unless it is declared already.
    pub(super) fn declare_file(
        &self,
        reference: &str,
        session: &SessionRecord,
    ) -> Result<(), crate::Error> {
        let (_, native) = recorded_file(session).map_err(|(_, why)| why)?;
        let id = native.parse::<uuid::Uuid>()?;
        if self
            .billing
            .roots()?
            .iter()
            .any(|root| root.session == native)
        {
            return Ok(());
        }
        let owner = crate::claude_code::billing::owner_principal(&session.owner.principal)?;
        Ok(self.declare_billing(id, reference, &owner, &session.session)?)
    }
}
