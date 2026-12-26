//! Keeps the programs that CortexKit installed up to date, without a question: the person
//! agreed to the program when they installed it. A copy of the person's own is never touched,
//! and neither is a program that isn't there or that they removed.
//!
//! After each check of the version list, a newer default is installed in the background as an
//! install by hand does it. It counts from the next start of a process. OpenCode's servers
//! outlive chats, so they change over at a moment when no answer runs
//! ([`by_itself`]).

use std::{cmp::Ordering, collections::BTreeMap, io, path::Path, sync::Weak, time::Duration};

use serde::{Deserialize, Serialize};

use super::{operations::explicit_path, StatusReader};
use crate::{
    harness_discovery::{DiscoverableHarness, Selection, SelectionMode, Source},
    harness_install::{ArtifactPlatform, Ended, FailureCause, InstallError, InstallTarget},
    harness_versions::{compare_versions, read_file, replace_file, Harness},
};

const FILE: &str = "harness-updates.json";
const MOST_BYTES: usize = 64 * 1024;

/// The list is checked about once an hour. A little less, so that a first failure is tried
/// again at the next check.
const FIRST_PAUSE: Duration = Duration::from_secs(50 * 60);
const LONGEST_PAUSE: Duration = Duration::from_secs(24 * 60 * 60);

/// [`FILE`], by the harness's name.
type Notes = BTreeMap<String, Note>;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Note {
    /// The folders of the version that was installed last without anybody having asked for it,
    /// and of the one that is being installed so.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    installed: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    failed: Option<Failed>,
}

/// The tries of one version that didn't work.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Failed {
    folder: String,
    /// The number of the list that named it.
    list: u64,
    times: u32,
    last_ms: u64,
    /// The program is here and doesn't start. Another download wouldn't change that.
    starts: bool,
    /// The cause that was logged.
    cause: String,
}

impl Failed {
    /// Whether `folder`, which the list number `list` names, may be tried now.
    fn allows(&self, folder: &str, list: u64, now_ms: u64) -> bool {
        if self.folder != folder {
            return true;
        }
        if !self.starts {
            return self.list != list;
        }
        let pause = FIRST_PAUSE
            .saturating_mul(1 << self.times.saturating_sub(1).min(16))
            .min(LONGEST_PAUSE);
        // A clock that was set back doesn't lengthen the pause.
        now_ms < self.last_ms || u128::from(now_ms - self.last_ms) >= pause.as_millis()
    }
}

fn read(root: &Path) -> Notes {
    match read_file(root, FILE, MOST_BYTES) {
        Ok(Some(bytes)) => serde_json::from_slice(&bytes).unwrap_or_else(|error| {
            tracing::warn!(%error, "the notes about program updates are damaged");
            Notes::default()
        }),
        Ok(None) => Notes::default(),
        Err(error) => {
            tracing::warn!(%error, "the notes about program updates can't be read");
            Notes::default()
        }
    }
}

/// Whether the version in `folder` was installed without anybody having asked for it, so that
/// nothing that runs may be cut off or held back for it.
pub(crate) fn by_itself(root: &Path, harness: DiscoverableHarness, folder: &str) -> bool {
    read(root)
        .get(Harness::from(harness).as_str())
        .is_some_and(|note| note.installed.iter().any(|it| it == folder))
}

/// Look for newer versions after each check of the version list, as long as `reader` lives.
/// Call it once this process alone uses the data folder.
pub(crate) async fn keep(reader: Weak<StatusReader>) {
    let Some(mut checks) = reader.upgrade().map(|reader| reader.list.checks()) else {
        return;
    };
    // The first check may have ended before this began.
    let mut due = *checks.borrow_and_update() > 0;
    loop {
        if due {
            let Some(reader) = reader.upgrade() else {
                return;
            };
            reader.update_own_copies().await;
        }
        if checks.changed().await.is_err() {
            return;
        }
        due = true;
    }
}

impl StatusReader {
    fn note(&self, harness: DiscoverableHarness, change: impl FnOnce(&mut Note)) -> io::Result<()> {
        let _one = self
            .notes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut notes = read(&self.root);
        let before = notes.clone();
        let name = Harness::from(harness).as_str();
        let mut note = notes.remove(name).unwrap_or_default();
        change(&mut note);
        if note != Note::default() {
            notes.insert(name.into(), note);
        }
        if notes == before {
            return Ok(());
        }
        replace_file(&self.root, FILE, &serde_json::to_vec(&notes)?)
    }

    /// A person asks for `harness`: what is installed now is what they wanted.
    pub(super) fn installs_by_hand(&self, harness: DiscoverableHarness) {
        if let Err(error) = self.note(harness, |note| note.installed.clear()) {
            tracing::warn!(%error, "the notes about program updates can't be written");
        }
    }

    pub(super) async fn update_own_copies(&self) {
        for harness in [
            DiscoverableHarness::ClaudeCode,
            DiscoverableHarness::Antigravity,
            DiscoverableHarness::OpenCode,
        ] {
            if let Some((target, list)) = self.newer_for_own_copy(harness).await {
                self.update_own_copy(harness, target, list).await;
            }
        }
    }

    /// The newer version for CortexKit's own copy of `harness`, if a process started now would
    /// run that copy, and the number of the list that names it.
    async fn newer_for_own_copy(
        &self,
        harness: DiscoverableHarness,
    ) -> Option<(InstallTarget, u64)> {
        let folder = match self.store.selected(harness, SelectionMode::Status) {
            Ok(copy) => copy?.version,
            // An install by hand repairs a damaged copy, and `harness.status` tells of it.
            Err(_) => return None,
        };
        let config = self.config_paths().ok()?;
        if explicit_path(&config, harness).is_some() {
            return None;
        }
        // A copy that the list calls broken runs no chat, and needs the newer one most.
        let used = self
            .find(harness, SelectionMode::Status, |found| match found {
                Selection::Ready(copy) => copy.source == Source::Thalamus,
                Selection::Broken(_) => true,
                Selection::NotInstalled => false,
            })
            .await;
        if !used {
            return None;
        }
        // OpenCode's folder names the set of its sign-in plugins after the version.
        let version = match harness {
            DiscoverableHarness::OpenCode => folder.split('+').next()?,
            _ => &*folder,
        };
        let platform = ArtifactPlatform::native()?;
        let (list, now) = self.snapshot();
        // Nobody waits for this, so it waits for a list that is current.
        let list = list.filter(|list| !list.ran_out(now))?;
        let default = list
            .eligible_default(harness.into(), platform.as_str(), now)
            .ok()?;
        let newer = compare_versions(default.version, version) == Some(Ordering::Greater)
            || default.renews_sign_ins(version, &folder);
        newer.then(|| (InstallTarget::from(&default), list.seq()))
    }

    async fn update_own_copy(
        &self,
        harness: DiscoverableHarness,
        target: InstallTarget,
        list: u64,
    ) {
        let name = Harness::from(harness).as_str();
        let folder = target.folder().to_owned();
        let failed = read(&self.root).remove(name).and_then(|note| note.failed);
        if failed.is_some_and(|failed| !failed.allows(&folder, list, now_ms())) {
            return;
        }
        // Noted before the version can be selected: whoever runs the old one asks then.
        let noted = self.note(harness, |note| {
            note.installed.retain(|it| *it != folder);
            note.installed.push(folder.clone());
        });
        let started = noted
            .map_err(|error| {
                let cause = FailureCause::of_io(&error, FailureCause::Internal);
                InstallError::failed(cause, error.to_string())
            })
            .and_then(|()| self.store.clear_damaged(harness, &target))
            .and_then(|()| {
                self.store
                    .start_in_background(harness, target, self.list.clone())
            });
        let ended = match started {
            Ok(Some(ended)) => ended.await.unwrap_or(Ended::MadeRoom),
            // The next check of the list comes back to it.
            Ok(None) => return,
            Err(error) => Ended::Done(Err(error)),
        };
        let done = matches!(ended, Ended::Done(Ok(())));
        let noted = self.note(harness, |note| {
            // One that a person asked for meanwhile isn't there any more, and stays away.
            note.installed.retain(|it| (*it == folder) == done);
            if done {
                note.failed = None;
            }
        });
        if let Err(error) = noted {
            tracing::warn!(%error, "the notes about program updates can't be written");
        }
        match ended {
            Ended::MadeRoom => {
                tracing::info!(target: "lifecycle", harness = name, version = folder,
                    "an update made room for what a person asked");
            }
            Ended::Done(Ok(())) => {
                tracing::info!(target: "lifecycle", harness = name, version = folder,
                    "CortexKit's own copy was updated");
            }
            Ended::Done(Err(error)) => self.note_failure(harness, folder, list, &error),
        }
    }

    /// The old copy stays in use, so this is no trouble that health has to tell.
    fn note_failure(
        &self,
        harness: DiscoverableHarness,
        folder: String,
        list: u64,
        error: &InstallError,
    ) {
        let name = Harness::from(harness).as_str();
        let cause = format!("{:?}", error.cause);
        let starts = !matches!(
            error.cause,
            FailureCause::DoesntStart | FailureCause::TookTooLong
        );
        let mut told = false;
        let noted = self.note(harness, |note| {
            let last = note.failed.take().filter(|last| last.folder == folder);
            told = last.as_ref().is_some_and(|last| last.cause == cause);
            note.failed = Some(Failed {
                times: last.map_or(0, |last| last.times).saturating_add(1),
                last_ms: now_ms(),
                folder: folder.clone(),
                list,
                starts,
                cause,
            });
        });
        if !told {
            tracing::warn!(harness = name, version = folder, %error,
                "CortexKit's own copy couldn't be updated; the old one stays in use");
        }
        if let Err(error) = noted {
            tracing::warn!(%error, "the notes about program updates can't be written");
        }
    }
}

fn now_ms() -> u64 {
    crate::now().0
}

/// Look now, as after a check of the list.
#[cfg(all(test, target_os = "linux", target_arch = "x86_64"))]
pub(super) async fn look(reader: &StatusReader) {
    reader.update_own_copies().await;
}

#[cfg(test)]
impl StatusReader {
    /// Note that `folder` was installed without anybody having asked for it.
    pub(crate) fn came_by_itself(&self, harness: DiscoverableHarness, folder: &str) {
        self.note(harness, |note| note.installed = vec![folder.into()])
            .unwrap();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_failed_update_is_tried_with_growing_pauses_up_to_a_day() {
        const MINUTE: u64 = 60_000;
        let mut failed = Failed {
            folder: "2".into(),
            list: 7,
            times: 1,
            last_ms: 1_000_000_000,
            starts: true,
            cause: String::new(),
        };
        for (times, minutes) in [(1, 50), (2, 100), (3, 200), (5, 800), (6, 1440), (90, 1440)] {
            failed.times = times;
            let due = failed.last_ms + minutes * MINUTE;
            // A newer list with the same version changes nothing.
            assert!(!failed.allows("2", 8, due - 1), "{times}");
            assert!(failed.allows("2", 7, due), "{times}");
        }
        assert!(failed.allows("3", 7, failed.last_ms), "another version");
        assert!(
            failed.allows("2", 7, failed.last_ms - 1),
            "the clock went back"
        );

        failed.starts = false;
        assert!(!failed.allows("2", 7, u64::MAX));
        assert!(failed.allows("2", 8, failed.last_ms));
    }
}
