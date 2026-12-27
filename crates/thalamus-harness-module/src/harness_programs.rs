//! Which program runs for a harness that `config.json` doesn't name one for: the person's
//! own copy, else Thalamus's. It is looked up when a process starts, not when the module
//! starts, so an install or an update counts from the next process on, without a restart.
//!
//! A harness with a section in `config.json` never gets here: its host runs exactly the
//! program the section names.

use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use tokio::{
    sync::{watch, Notify},
    task::JoinHandle,
};

use crate::{
    harness_discovery::{
        DiscoverableHarness, FailureKind, Selection, SelectionMode, Source, Unusable,
    },
    harness_install::{FailureCause, InstallStore, SignInPlugin, VersionPin},
    harness_ops::StatusReader,
    harness_versions::Harness,
    opencode2::installed::own::{Own, Taken},
    runner::program_refusal::NoProgram,
};

/// Nothing tells the module that a person installed or removed their own copy.
pub(crate) const LOOK_AGAIN: Duration = Duration::from_secs(60);

/// How often a process whose exit couldn't be waited for is looked at again.
const GONE_POLL: Duration = Duration::from_secs(1);

/// A program one process is about to be started from.
pub(crate) struct Program {
    pub path: PathBuf,
    pub version: String,
    /// The sign-in plugins installed with OpenCode; empty for every other harness.
    pub sign_ins: Vec<SignInPlugin>,
    /// Keeps Thalamus's own copy from being removed. Hold it until the process is proven
    /// gone; the person's copy has none.
    pub pin: Option<VersionPin>,
    /// The person's own OpenCode, which isn't run in place.
    pub own: Option<OwnProgram>,
}

pub(crate) enum OwnProgram {
    /// [`Program::path`] is theirs, and it works.
    Found,
    /// Theirs is probably being updated. This copy goes on meanwhile.
    Meanwhile(Taken),
}

/// Why a start got no program.
pub(crate) enum NotStarted {
    /// Nothing changes by trying again: the person has to install or update.
    Missing(NoProgram),
    /// The copy didn't answer this time, which a busy computer can cause.
    Unanswered(Unusable),
}

impl NotStarted {
    pub(crate) fn reason(self) -> String {
        match self {
            Self::Missing(NoProgram::NotInstalled) => "it isn't installed".into(),
            Self::Missing(
                NoProgram::Broken(why) | NoProgram::Outdated(why) | NoProgram::NoAnswer(why),
            ) => why,
            Self::Unanswered(why) => why.reason,
        }
    }
}

/// What a harness's last look found: the version that would run, or why none can.
pub(crate) type Found = Result<String, NoProgram>;

fn found(result: &Result<Program, NotStarted>) -> Found {
    match result {
        Ok(program) => Ok(program.version.clone()),
        Err(NotStarted::Missing(missing)) => Err(missing.clone()),
        Err(NotStarted::Unanswered(why)) => Err(match why.cause {
            FailureCause::TookTooLong => NoProgram::NoAnswer(why.reason.clone()),
            _ => NoProgram::Broken(why.reason.clone()),
        }),
    }
}

fn no_answer(found: &Found) -> bool {
    matches!(found, Err(NoProgram::NoAnswer(_)))
}

/// The module's one answer to which program runs. It shares the install store, the version
/// list and the finished probes with `harness.status` ([`StatusReader`]).
pub(crate) struct Programs {
    reader: Arc<StatusReader>,
    harnesses: [Watched; 4],
    /// The person's Pi and what CortexKit runs of it.
    pub(crate) pi: Arc<crate::pi_program::PersonsPi>,
    /// The versions that running OpenCode servers were started from.
    pub(crate) opencode: crate::opencode2::installed::running::Running,
}

#[derive(Default)]
struct Watched {
    found: watch::Sender<Option<Found>>,
    look: Notify,
}

/// Stops following a harness's program when dropped.
pub(crate) struct Following(JoinHandle<()>);

impl Following {
    pub(crate) fn spawn(task: impl std::future::Future<Output = ()> + Send + 'static) -> Self {
        Self(tokio::spawn(task))
    }
}

impl Drop for Following {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl Programs {
    pub(crate) fn new(reader: Arc<StatusReader>) -> Arc<Self> {
        Arc::new(Self {
            pi: crate::pi_program::PersonsPi::new(reader.clone()),
            reader,
            harnesses: Default::default(),
            opencode: Default::default(),
        })
    }

    /// For tests that open a runner without a module around it.
    #[cfg(test)]
    pub(crate) fn stand_in(root: &Path) -> Arc<Self> {
        Self::new(Arc::new(StatusReader::stored(root.to_owned())))
    }

    /// The module's data folder.
    pub(crate) fn root(&self) -> &Path {
        self.reader.root()
    }

    /// `host` runs servers from the installed OpenCode, and stops them for a removal.
    pub(crate) fn set_opencode(&self, host: &Arc<crate::opencode2::Opencode2Host>) {
        self.reader.set_opencode(host);
    }

    /// Keep the installed versions that servers of an earlier instance still run from.
    /// `false` when one of them couldn't be told: nothing may then clean up OpenCode's
    /// versions, which would otherwise be safe from here on.
    #[must_use]
    pub(crate) fn hold_carried(&self) -> bool {
        self.opencode
            .hold_carried(self.root(), self.store(), self.own_opencode())
    }

    pub(crate) fn reader(&self) -> &Arc<StatusReader> {
        &self.reader
    }

    pub(crate) fn own_opencode(&self) -> &Arc<Own> {
        self.reader.own_opencode()
    }

    pub(crate) fn store(&self) -> &InstallStore {
        self.reader.store()
    }

    fn watched(&self, harness: DiscoverableHarness) -> &Watched {
        &self.harnesses[match harness {
            DiscoverableHarness::ClaudeCode => 0,
            DiscoverableHarness::Antigravity => 1,
            DiscoverableHarness::OpenCode | DiscoverableHarness::OpenCodeSignIns => 2,
            DiscoverableHarness::Pi => 3,
        }]
    }

    /// The program to start a process of `harness` from now. Its version is asked again,
    /// also when nothing seems to have changed, and Thalamus's own copy is pinned from
    /// before its folder is read.
    pub(crate) async fn launch(&self, harness: DiscoverableHarness) -> Result<Program, NotStarted> {
        let result = self.search(harness, SelectionMode::Launch).await;
        self.noticed(harness, &found(&result));
        result
    }

    /// The version a process started now would run, or why none can start. It starts
    /// nothing but a version probe, whose answer is kept while the file stays the same.
    pub(crate) async fn available(&self, harness: DiscoverableHarness) -> Found {
        let found = found(&self.search(harness, SelectionMode::Status).await);
        self.noticed(harness, &found);
        found
    }

    async fn search(
        &self,
        harness: DiscoverableHarness,
        mode: SelectionMode,
    ) -> Result<Program, NotStarted> {
        let mut outdated = None;
        let result = self
            .reader
            .find(harness, mode, |selection| match selection {
                Selection::Ready(copy) => Ok(Program {
                    path: copy.path,
                    version: copy.version,
                    sign_ins: copy.sign_ins,
                    pin: copy.guard,
                    own: (harness == DiscoverableHarness::OpenCode
                        && copy.source == Source::Person)
                        .then_some(OwnProgram::Found),
                }),
                Selection::NotInstalled => Err(NotStarted::Missing(NoProgram::NotInstalled)),
                Selection::Broken(failure) => Err(match failure.kind {
                    FailureKind::KnownBroken {
                        reason, version, ..
                    } => {
                        let reason = reason.into_owned();
                        let outdated_generation = harness == DiscoverableHarness::OpenCode
                            && thalamus_harness_opencode::host::is_opencode_1(&version);
                        if failure.source == Source::Person {
                            outdated = failure.path.map(|path| (path, version));
                        }
                        NotStarted::Missing(if outdated_generation {
                            NoProgram::Outdated(reason)
                        } else {
                            NoProgram::Broken(reason)
                        })
                    }
                    FailureKind::Failed(why) => NotStarted::Unanswered(why),
                }),
            })
            .await;
        if harness != DiscoverableHarness::OpenCode {
            return result;
        }
        let own = self.own_opencode();
        if matches!(&result, Ok(program) if program.own.is_some()) {
            own.found();
            return result;
        }
        if let Some(taken) = own.meanwhile(outdated.as_ref().map(|(path, _)| path.as_path())) {
            return Ok(Program {
                path: PathBuf::new(),
                version: taken.version().to_owned(),
                sign_ins: Vec::new(),
                pin: None,
                own: Some(OwnProgram::Meanwhile(taken)),
            });
        }
        own.not_found(
            outdated
                .as_ref()
                .map(|(path, version)| (path.as_path(), version.as_str())),
        );
        if result.is_ok() && own.leave() {
            self.store().announce();
        }
        result
    }

    /// What the follower last published.
    pub(crate) fn last(&self, harness: DiscoverableHarness) -> Option<Found> {
        self.watched(harness).found.borrow().clone()
    }

    /// Have the follower look when an answer differs from what it last published. Only the
    /// follower publishes, so an answer that took long can't replace a newer one.
    fn noticed(&self, harness: DiscoverableHarness, found: &Found) {
        if no_answer(found) {
            return;
        }
        let watched = self.watched(harness);
        let same = watched.found.borrow().as_ref() == Some(found);
        if !same {
            watched.look.notify_one();
        }
    }

    /// Wakes when a program for `harness` appeared, went, or changed its version.
    pub(crate) fn changes(&self, harness: DiscoverableHarness) -> watch::Receiver<Option<Found>> {
        self.watched(harness).found.subscribe()
    }

    /// Call `publish` with what each look that differs from the last one found.
    pub(crate) fn on_change(
        &self,
        harness: DiscoverableHarness,
        publish: impl Fn(&Found) + Send + 'static,
    ) -> Following {
        let mut changes = self.changes(harness);
        Following(tokio::spawn(async move {
            loop {
                if let Some(found) = changes.borrow_and_update().as_ref() {
                    publish(found);
                }
                if changes.changed().await.is_err() {
                    return;
                }
            }
        }))
    }

    /// Keep [`Self::changes`] current: look at once after an install, a removal, a newer
    /// version list, a status read, or a differing answer above, and once a minute.
    pub(crate) fn follow(self: &Arc<Self>, harness: DiscoverableHarness) -> Following {
        let programs = self.clone();
        Following(tokio::spawn(async move {
            let mut selection = programs.reader.store().selection_changed();
            let mut list = programs.reader.list().accepted();
            let mut status = programs.reader.looked();
            let watched = programs.watched(harness);
            loop {
                // Marked as seen before the look, so a change during it causes another.
                selection.borrow_and_update();
                list.borrow_and_update();
                status.borrow_and_update();
                let result = programs.search(harness, SelectionMode::Status).await;
                if let Ok(Program {
                    path,
                    version,
                    own: Some(OwnProgram::Found),
                    ..
                }) = &result
                {
                    programs.renew_own(path, version).await;
                }
                if harness == DiscoverableHarness::OpenCode {
                    // A holder keeps its server's copy for a moment after the server's end, so
                    // the clean-up at that end can come too early.
                    programs.own_opencode().sweep();
                }
                let found = found(&result);
                watched.found.send_if_modified(|last| {
                    // A program that was too slow to answer is still the one found before.
                    let changed = !no_answer(&found) && last.as_ref() != Some(&found);
                    if changed {
                        tracing::info!(target: "lifecycle", harness = Harness::from(harness).as_str(),
                            version = found.as_ref().ok(), missing = found.as_ref().err().map(NoProgram::code),
                            "the harness's program changed");
                        *last = Some(found);
                    }
                    changed
                });
                // The senders live as long as `programs`, so none of these can fail.
                tokio::select! {
                    _ = selection.changed() => {}
                    _ = list.changed() => {}
                    _ = status.changed() => {}
                    () = watched.look.notified() => {}
                    () = tokio::time::sleep(LOOK_AGAIN) => {}
                }
            }
        }))
    }
}

/// A started process's hold on Thalamus's own copy of its program. Dropping it keeps the pin
/// until the process is proven gone.
pub(crate) struct Hold {
    pin: Option<VersionPin>,
    /// Where the process was recorded when it started.
    folder: PathBuf,
}

impl Hold {
    pub(crate) fn new(pin: Option<VersionPin>, folder: &Path) -> Self {
        Self {
            pin,
            folder: folder.to_owned(),
        }
    }

    /// Let go at once if the process is gone, as one that was waited for is.
    pub(crate) fn release_if_gone(&mut self) {
        if earlier_gone(&self.folder) {
            self.pin = None;
        }
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        let Some(pin) = self.pin.take() else {
            return;
        };
        // Without a runtime the module is ending, and its pins with it.
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(release_when_gone(pin, std::mem::take(&mut self.folder)));
        }
    }
}

/// Whether the process last started in `folder`, a chat's private folder, is proven gone.
pub(crate) fn earlier_gone(folder: &Path) -> bool {
    match crate::claude_code::process::earlier_launch(folder) {
        Ok(None) => true,
        Ok(Some(earlier)) => thalamus_harness::process_identity::proven_gone(&earlier),
        Err(_) => false,
    }
}

/// Hold `pin` until the process last started in `folder` is proven gone. Only for a process
/// whose exit wasn't reaped, which proves it at once.
pub(crate) async fn release_when_gone(pin: VersionPin, folder: PathBuf) {
    while !earlier_gone(&folder) {
        tokio::time::sleep(GONE_POLL).await;
    }
    drop(pin);
}

/// Whether some copy of `harness` is on this computer, without starting it. For the doctor,
/// which may not run programs, and so can't tell a working copy from a broken one.
pub(crate) fn any_copy(root: &Path, harness: DiscoverableHarness) -> bool {
    StatusReader::stored(root.to_owned()).any_copy(harness)
}

#[cfg(all(test, target_os = "linux", target_arch = "x86_64"))]
mod tests;
