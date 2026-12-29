//! The program and the plugin a session's process is started with, and how long the program's
//! pin is held.
use super::start_error::{LaunchPrerequisite, StartError};
use super::*;
use crate::harness_discovery::DiscoverableHarness;
use crate::harness_programs::{earlier_gone, NotStarted, Program, Programs};
use crate::runner::program_refusal::{NoProgram, ProgramCheck};
use crate::runner::serves::{Absent, NoList};
use crate::runtime_trees::RuntimeTree;

const CLAUDE: DiscoverableHarness = DiscoverableHarness::ClaudeCode;

/// Where this host's program and plugin come from.
pub(super) enum Source {
    /// `config.json` names the program, and it has to be a release this build knows.
    Configured(super::super::Config),
    /// The copy on this computer now, with the plugin this build carries.
    Installed(Arc<Programs>),
}

impl ClaudeCodeHost {
    /// A host that runs whichever Claude Code this computer has when a process starts.
    pub(crate) fn installed(ledger: SharedLedger, programs: Arc<Programs>) -> Arc<Self> {
        let root = programs.root().to_owned();
        Self::with_source(ledger, Source::Installed(programs), &root)
    }

    /// Why Claude Code can't load the module's plugin, if it can't.
    pub(super) fn plugin_problem(&self) -> Option<String> {
        match &self.source {
            Source::Configured(config) => self.plugin().err().or_else(|| config.plugin_problem()),
            Source::Installed(_) => self.plugin().err(),
        }
    }

    /// The folder of the plugin a process loads now. The plugin this build carries is checked
    /// each time, and written again if a file of it changed.
    pub(super) fn plugin(&self) -> Result<Option<PathBuf>, String> {
        let tree = RuntimeTree::ClaudeCode;
        let root = match &self.source {
            Source::Configured(config) => {
                let root = self.folder.parent().expect("Claude Code's data folder");
                if config.plugin.as_deref() != Some(tree.folder(root).as_path()) {
                    return Ok(config.plugin.clone());
                }
                root
            }
            Source::Installed(programs) => programs.root(),
        };
        tree.prepare(root)
            .map(Some)
            .map_err(|error| format!("Claude Code's plugin can't be written: {error}"))
    }

    /// The program for a process started now.
    pub(super) async fn program(&self) -> Result<Program, StartError> {
        match &self.source {
            Source::Configured(config) => {
                let version = self
                    .checked_version(config)
                    .await
                    .map_err(|why| LaunchPrerequisite::Version.start_error(why))?;
                Ok(Program {
                    path: config.executable.clone(),
                    version: version.to_owned(),
                    sign_ins: Vec::new(),
                    pin: None,
                    own: None,
                })
            }
            Source::Installed(programs) => programs.launch(CLAUDE).await.map_err(|why| match why {
                NotStarted::Missing(missing) => {
                    let reason = missing.refusal(super::super::HARNESS).message;
                    LaunchPrerequisite::Program(missing.code()).start_error(reason)
                }
                NotStarted::Unanswered(why) => StartError::Failed(why.reason),
            }),
        }
    }

    /// Whether a new session's program can run, asked before its folder is made.
    pub(super) async fn check_new_session_program(&self) -> Result<(), Value> {
        match &self.source {
            Source::Configured(config) => self
                .checked_version(config)
                .await
                .map(|_| ())
                .map_err(|error| LaunchPrerequisite::Version.refusal(error)),
            Source::Installed(programs) => programs
                .available(CLAUDE)
                .await
                .map(|_| ())
                .map_err(|missing| missing.launch_reply(super::super::HARNESS)),
        }
    }

    /// The version a process started now would run, if one can start.
    pub(super) async fn version_now(&self) -> Result<String, NoProgram> {
        match &self.source {
            Source::Configured(config) => self
                .checked_version(config)
                .await
                .map(str::to_owned)
                .map_err(NoProgram::Broken),
            Source::Installed(programs) => programs.available(CLAUDE).await,
        }
    }

    pub(super) fn program_check<'a>(&'a self, key: Option<&str>) -> Option<ProgramCheck<'a>> {
        let Source::Installed(programs) = &self.source else {
            return None;
        };
        let running = key.is_some_and(|key| {
            self.sessions
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .get(key)
                .is_some_and(|session| session.running().is_some())
        });
        if running {
            return None;
        }
        Some(Box::pin(
            async move { programs.available(CLAUDE).await.err() },
        ))
    }

    /// The models left out of what this host serves, or what to say while nothing can run. A
    /// configured program is served whatever its state, as its operator set it up.
    pub(crate) async fn unserved_models(&self) -> Result<Vec<String>, NoList> {
        match &self.source {
            Source::Configured(_) => Ok(self.excluded_models().await),
            Source::Installed(programs) => {
                let found = match programs.available(CLAUDE).await {
                    Err(why @ NoProgram::NoAnswer(_)) => programs.last(CLAUDE).unwrap_or(Err(why)),
                    found => found,
                };
                let version = found.map_err(|why| NoList::from(&why))?;
                // Every start would be refused, so routing shouldn't choose Claude Code.
                self.check_managed_settings()
                    .map_err(|_| NoList::Absent(Absent::NotAllowed))?;
                Ok(excluded_by(&version))
            }
        }
    }

    /// The version of the program that would run, for checking a moved chat's journal.
    pub(crate) async fn move_version(&self) -> Result<String, NoProgram> {
        self.check_managed_settings().map_err(NoProgram::Broken)?;
        if let Some(problem) = self.plugin_problem() {
            return Err(NoProgram::Broken(problem));
        }
        match &self.source {
            Source::Configured(config) => {
                process::move_version(&config.executable, &self.folder.join("version-check")).await
            }
            Source::Installed(programs) => programs.available(CLAUDE).await,
        }
    }

    /// Delete the plugin folders of other builds, unless a Claude Code an earlier instance
    /// started may still be reading its own: hooks run for as long as the process does.
    pub(crate) fn remove_other_plugins(&self) {
        let Source::Installed(programs) = &self.source else {
            return;
        };
        if let Err(error) = self.all_earlier_gone().and_then(|gone| match gone {
            true => RuntimeTree::ClaudeCode.remove_others(programs.root()),
            false => Ok(()),
        }) {
            tracing::warn!(target: "claude_code", %error, "the plugin folders of other builds are kept");
        }
    }

    fn all_earlier_gone(&self) -> std::io::Result<bool> {
        let sessions = match std::fs::read_dir(self.folder.join("sessions")) {
            Ok(sessions) => sessions,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(true),
            Err(error) => return Err(error),
        };
        for session in sessions {
            if !earlier_gone(&session?.path()) {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

/// Before 2.1.354 both 5.6 models silently turn medium into high and advertise only a
/// quarter of the output budget.
pub(super) fn excluded_by(version: &str) -> Vec<String> {
    use std::cmp::Ordering::{Equal, Greater};
    match crate::harness_versions::compare_versions(version, "2.1.354") {
        Some(Equal | Greater) => Vec::new(),
        _ => super::super::EFFORT_56_MODELS.map(String::from).to_vec(),
    }
}
