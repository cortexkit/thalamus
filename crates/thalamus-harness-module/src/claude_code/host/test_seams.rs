//! Switches the Claude Code host's tests set to hold it in a given state: shared,
//! process-wide records keyed by session, read by the host where the behaviour they
//! change happens. None of them exists outside test builds.

use std::sync::{Arc, Mutex};

/// For tests: how many passes each session's follower has made, by session id.
pub(super) static FOLLOW_PASSES: Mutex<std::collections::BTreeMap<uuid::Uuid, u64>> =
    Mutex::new(std::collections::BTreeMap::new());

/// For tests: sessions, by reference, whose model requests the gateway sends as Claude
/// Code wrote them (apart from tool names), as builds before the gateway rendered each
/// request from the plan did, so a test can hold the requests such a build sent.
pub(crate) static AS_WRITTEN: Mutex<std::collections::BTreeSet<String>> =
    Mutex::new(std::collections::BTreeSet::new());

/// For tests: the text the gateway takes Claude Code to send for a session's plan, by
/// session reference, in place of the one it reads.
pub(crate) static PLAN_TEXTS: Mutex<std::collections::BTreeMap<String, String>> =
    Mutex::new(std::collections::BTreeMap::new());

/// For tests: how many main requests of each session, by session reference, ended with a
/// row Claude Code wrote to go on with its running turn, so planned no run start.
pub(crate) static CONTINUATIONS: Mutex<std::collections::BTreeMap<String, u32>> =
    Mutex::new(std::collections::BTreeMap::new());

/// A completed turn alone does not prove that the gateway recognized its prompt.
pub(crate) static UNMATCHED_PROMPTS: Mutex<std::collections::BTreeSet<String>> =
    Mutex::new(std::collections::BTreeSet::new());

/// For tests: sessions whose follower keys every entry by its content hash
/// ([`super::journal::EntryRef::hash_mid`]), by session reference, as builds before
/// provider message ids did, so a test can hold the history such a build stored.
pub(crate) static HASH_IDS: Mutex<std::collections::BTreeSet<String>> =
    Mutex::new(std::collections::BTreeSet::new());

/// For tests: a delivery held between its hand-over (the ledger's `HandedToHost`
/// transition) and its stdin write. The delivery adds a permit to `reached` once it is
/// there, and waits for one on `go`.
pub(crate) struct DeliverPause {
    pub(crate) reached: tokio::sync::Semaphore,
    pub(crate) go: tokio::sync::Semaphore,
}

/// For tests: the next delivery to each session, by session reference, that pauses as
/// [`DeliverPause`] says.
pub(crate) static DELIVER_PAUSES: Mutex<std::collections::BTreeMap<String, Arc<DeliverPause>>> =
    Mutex::new(std::collections::BTreeMap::new());

/// For tests: the sessions, by reference, whose passes over the session file wait: a
/// pass ends at once, marked to run again, until the session is taken out of this list.
/// Other readers of the file read it meanwhile.
pub(crate) static PAUSED_PASSES: Mutex<std::collections::BTreeSet<String>> =
    Mutex::new(std::collections::BTreeSet::new());

/// For tests: sessions, by reference, whose Claude Code process the test plays. A delivery
/// takes the session's process to be running without starting one (its stdin line goes
/// nowhere), and the test tells the host what that process wrote to its stdout
/// ([`ClaudeCodeHost::played_stdout`]) and to its session file.
pub(crate) static PLAYED_PROCESSES: Mutex<std::collections::BTreeSet<String>> =
    Mutex::new(std::collections::BTreeSet::new());

/// For tests: sessions, by reference, whose running process isn't told its tools changed
/// when a plan change's tools are put on it, as if it had no event stream open, so it is
/// started again on them instead.
pub(crate) static SUPPRESSED_RELISTS: Mutex<std::collections::BTreeSet<String>> =
    Mutex::new(std::collections::BTreeSet::new());

/// For tests: sessions, by reference, whose process can't be started on a plan change's
/// tools.
pub(crate) static FAILED_RELAUNCHES: Mutex<std::collections::BTreeSet<String>> =
    Mutex::new(std::collections::BTreeSet::new());

/// For tests: sessions, by reference, whose running process is answered the plan in
/// effect's tools when it asks for a plan change's, so its next request offers the tools
/// it had. A process started afterwards is answered the change's.
pub(crate) static STALE_LISTS: Mutex<std::collections::BTreeSet<String>> =
    Mutex::new(std::collections::BTreeSet::new());

/// For tests: sessions, by reference, whose run selection file the host leaves as it is
/// when a prompt goes out, as if writing it failed, so the mod's hook can't read the run's
/// selection. The host still records the selection the gateway checks requests against.
pub(crate) static UNWRITTEN_SELECTIONS: Mutex<std::collections::BTreeSet<String>> =
    Mutex::new(std::collections::BTreeSet::new());

// Test-only helpers on the host itself, kept here so the host's file stays small.
mod host_helpers {
    use super::super::*;

    impl ClaudeCodeHost {
        /// The played process of the session hosted under `key` wrote stdout `line`
        /// ([`PLAYED_PROCESSES`]).
        pub(crate) fn played_stdout(&self, key: &str, line: &str) {
            let session = self.session(key).expect("the session is hosted");
            let generation = session
                .state
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .generation;
            if let Some(event) = stream::event(line) {
                session.mark(|state| apply(state, generation, event));
            }
        }

        /// Whether the prompt `uuid` is on its way to the played process of that session. A
        /// receipt says so a moment earlier, and a process can't take a prompt before.
        pub(crate) fn played_got(&self, key: &str, uuid: &str) -> bool {
            let session = self.session(key).expect("the session is hosted");
            let state = session.state.lock().unwrap_or_else(|p| p.into_inner());
            state.prompts.contains_key(uuid)
        }

        /// The played process of the session hosted under `key` exited.
        pub(crate) fn played_exit(&self, key: &str) {
            let session = self.session(key).expect("the session is hosted");
            let generation = session
                .state
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .generation;
            self.exited(&session, generation);
        }

        /// Kill the Claude Code process of the session the runner names `session_ref`, as a
        /// crash of Claude Code would end it.
        #[cfg(unix)]
        pub(crate) fn kill_process(&self, session_ref: &str) {
            let session = self
                .by_reference(session_ref)
                .expect("the session is hosted");
            let live = session.running().expect("Claude Code runs");
            let _ = thalamus_harness::process_identity::signal_owned_process(
                &live.owned,
                libc::SIGKILL,
            );
        }

        /// How many times a Claude Code process was started for the session the runner names
        /// `session_ref`.
        pub(crate) fn process_starts(&self, session_ref: &str) -> u64 {
            let session = self
                .by_reference(session_ref)
                .expect("the session is hosted");
            let starts = session
                .state
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .generation;
            starts
        }

        /// The tools the next Claude Code process of the session the runner names
        /// `session_ref` starts on, and the generation of the plan change the host puts on
        /// the session's process, if it puts one on it.
        pub(crate) fn tools_to_start_on(&self, session_ref: &str) -> (Value, Option<u64>) {
            let session = self
                .by_reference(session_ref)
                .expect("the session is hosted");
            let surface = self
                .runner()
                .expect("the runner is attached")
                .surface_on_record(session_ref)
                .expect("the session's surface");
            let installing = session
                .installing
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .clone();
            (
                start_tools(installing.as_ref(), &surface),
                installing.map(|change| change.generation),
            )
        }

        /// Run the gateway's plan check for a request from a simulated Claude Code process.
        pub(crate) async fn played_run_start_plan(
            &self,
            session_ref: &str,
            tools: &Value,
            sent: &Value,
        ) -> Result<Option<super::super::super::gateway::RenderPlan>, crate::runner::Refusal>
        {
            let session = self
                .by_reference(session_ref)
                .expect("the session is hosted");
            let runner = self.runner().expect("the runner is attached");
            let launched = LaunchedPlan {
                system: String::new(),
                tools: tools.clone(),
                version: "".into(),
            };
            let body = serde_json::to_vec(sent).expect("a request body");
            let request = super::super::super::gateway::MainRequest {
                model: sent["model"].as_str().expect("the request model"),
                body: &body,
                sent,
            };
            let prompt = super::super::super::gateway::turn_prompt(sent).expect("the turn prompt");
            self.run_start_plan(&runner, &session, &request, &launched, &prompt)
                .await
        }

        /// The call keys a launch of the process of the session the runner names `session_ref`
        /// hands its tool lane ([`SessionKeys`]), for tests.
        #[cfg(test)]
        pub(crate) fn call_keys(
            &self,
            session_ref: &str,
        ) -> Arc<dyn super::super::super::mcp::CallKeys> {
            let session = self
                .by_reference(session_ref)
                .expect("the session is hosted");
            Arc::new(SessionKeys {
                session: Arc::downgrade(&session),
                host: self.me.clone(),
            })
        }

        /// What the session the runner names `session_ref` makes of its run's first model
        /// request, Claude Code having sent `sent`, while the host puts a plan change's tools
        /// on the session's process ([`Self::installed_tools`]).
        pub(crate) async fn first_request_tools(
            &self,
            session_ref: &str,
            sent: &Value,
        ) -> Result<Option<String>, crate::runner::Refusal> {
            let session = self
                .by_reference(session_ref)
                .expect("the session is hosted");
            let runner = self.runner().expect("the runner is attached");
            let change = session
                .installing
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .clone()
                .expect("a plan change's tools are being put on the process");
            let body = serde_json::to_vec(sent).expect("a request body");
            let request = super::super::super::gateway::MainRequest {
                model: sent["model"].as_str().unwrap_or_default(),
                body: &body,
                sent,
            };
            self.installed_tools(&runner, &session, &request, change)
                .await
        }
    }
}
