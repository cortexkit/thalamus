//! A start that can't go on yet: a mistake in the settings, a store that doesn't open, a
//! locked vault. The module stays up, names the cause on health, answers each message at
//! once with the same sentence (`transient`, which its sender tries again) and starts by
//! itself once the cause is gone. Ending the process instead would use up the few restarts
//! the daemon allows and leave the module down after the repair.

use super::Serving;
use crate::{
    causes::{HarnessCause, SettingEffect},
    drain::Drain,
    health::Health,
    settings::FileProblem,
    Error,
};
use cortexkit_store::StoreError;
use std::{
    error::Error as StdError,
    future::Future,
    io,
    path::{Path, PathBuf},
    time::{Duration, SystemTime},
};
use subc_protocol::session::HEALTH_SUMMARY_MAX_CHARS;
use tokio::sync::watch;

pub(crate) const WAITING_FOR_VAULT: &str =
    "Waiting for the Credential Vault. Unlock it if it is locked.";
pub(crate) const NEWER_STORE: &str = "This computer's chats were last used by a newer version of Third-Party Harnesses. Update it again.";
pub(crate) const OLDER_STORE: &str = "This computer's chats come from a much older version of Third-Party Harnesses. Install a version in between first, then this one.";
pub(crate) const RUNNING_HOSTS: &str = "Agents that another version of Third-Party Harnesses started are still running. It starts by itself once they have ended.";
const DISK_FULL: &str = "The disk is full, so Third-Party Harnesses can't open its data. Free some space, and it starts by itself.";
const RESTORE_CUT_OFF: &str = "A restore from the backup stopped halfway. Start the same restore again, and Third-Party Harnesses starts by itself once it is done. No chat is lost.";
pub(crate) const STORE_DAMAGED: &str = "The database of Third-Party Harnesses is damaged, so its chats can't go on. A backup can bring it back: run ck doctor. The damaged file stays as it is.";
const STORE_IN_USE: &str = "Another copy of Third-Party Harnesses is still using its data. This one starts by itself once the other has ended.";

/// How long a start waits for the vault before health and the refusals say so: most vaults
/// answer within milliseconds, and a message is better kept for a moment than refused.
const VAULT_PATIENCE: Duration = Duration::from_secs(3);
/// How often a start held by its settings looks whether one of their files changed.
const LOOK_AT_FILES: Duration = Duration::from_secs(1);

/// The daemon's config gate refused to deliver settings, or delivered some that this module
/// can't use.
#[derive(Debug)]
pub(crate) struct SettingsRefused {
    /// What the daemon, or this module's own check of the delivered settings, says.
    pub said: String,
    /// What is wrong in the person's file as this module reads it. The daemon names at most
    /// the setting; this adds the file and the reason.
    pub file: Option<FileProblem>,
}

impl std::fmt::Display for SettingsRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.said)?;
        match &self.file {
            Some(file) => write!(f, "; {file}"),
            None => Ok(()),
        }
    }
}

impl StdError for SettingsRefused {}

/// A restore from the backup stopped while it exchanged the store's files.
#[derive(Debug)]
pub(crate) struct RestoreCutOff;

impl std::fmt::Display for RestoreCutOff {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(RESTORE_CUT_OFF)
    }
}

impl StdError for RestoreCutOff {}

/// The store in `folder` didn't open.
#[derive(Debug)]
pub(crate) struct StoreNotOpened {
    pub error: StoreError,
    pub folder: PathBuf,
}

impl std::fmt::Display for StoreNotOpened {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&crate::removals::describe(&self.error))
    }
}

impl StdError for StoreNotOpened {}

/// A file's last change and length, or `None` while it can't be looked at.
type FileStamp = Option<(SystemTime, u64)>;

pub(super) async fn stamps(files: [&Path; 2]) -> [FileStamp; 2] {
    let stamp = |path| async move {
        let found = tokio::fs::metadata(path).await.ok()?;
        Some((found.modified().ok()?, found.len()))
    };
    let [one, two] = files;
    [stamp(one).await, stamp(two).await]
}

/// Shows why a start waits, and waits for its next attempt.
pub(crate) struct Hold<'a> {
    health: &'a Health,
    serving: &'a watch::Sender<Serving>,
    drain: &'a Drain,
    /// The reason shown now. It is logged once, not at every attempt that meets it again.
    shown: Option<String>,
}

impl<'a> Hold<'a> {
    pub(crate) fn new(
        health: &'a Health,
        serving: &'a watch::Sender<Serving>,
        drain: &'a Drain,
    ) -> Self {
        Self {
            health,
            serving,
            drain,
            shown: None,
        }
    }

    /// The settings can't be used.
    pub(super) fn settings(&mut self, error: &Error) {
        let sentence = settings_sentence(error);
        let setting = settings_file_problem(error)
            .map(|file| &file.problem.pointer)
            .filter(|pointer| {
                // JSON Pointer escapes slashes in keys. Don't send escaped keys or arbitrary
                // names that could contain a personal path instead of a setting name.
                !pointer.is_empty()
                    && pointer.len() <= 400
                    && pointer
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || b"/_.-".contains(&c))
            })
            .cloned();
        self.health.settings(
            Some(error.to_string()),
            sentence.clone(),
            Vec::new(),
            Some(HarnessCause::SettingUnusable {
                setting,
                effect: SettingEffect::NotStarted,
            }),
        );
        self.show(error, sentence);
    }

    /// The start failed after its settings were read.
    pub(crate) fn start(&mut self, error: &Error) {
        let sentence = start_sentence(error);
        self.health
            .held(error.to_string(), sentence.clone(), start_cause(error));
        self.show(error, sentence);
    }

    fn show(&mut self, error: &Error, sentence: String) {
        let reason = error.to_string();
        if self.shown.as_ref() != Some(&reason) {
            tracing::warn!(target: "lifecycle", reason = "start_held", %error,
                "the start can't go on yet; trying again by itself");
            self.shown = Some(reason);
        }
        self.serving.send_replace(Serving::Refused(sentence));
    }

    pub(crate) fn holding(&self) -> bool {
        self.shown.is_some()
    }

    /// The start goes on: messages wait for it again instead of being refused.
    pub(crate) fn over(&mut self) {
        if self.shown.take().is_some() {
            self.health.preflight_passed();
            self.serving.send_replace(Serving::Starting);
        }
    }

    /// Wait until the next attempt is due. `false` once a drain notice came: the start is
    /// not tried again.
    pub(crate) async fn wait(&self, every: Duration) -> bool {
        tokio::select! {
            biased;
            _ = self.drain.draining() => false,
            _ = tokio::time::sleep(every) => true,
        }
    }

    /// [`Self::wait`], ending early when a file in `files` no longer has the stamp taken
    /// before the failed attempt read it.
    pub(super) async fn wait_for_files(
        &self,
        every: Duration,
        files: [&Path; 2],
        before: [FileStamp; 2],
    ) -> bool {
        let changed = async {
            while stamps(files).await == before {
                tokio::time::sleep(LOOK_AT_FILES).await;
            }
        };
        tokio::select! {
            biased;
            goes_on = self.wait(every) => goes_on,
            _ = changed => true,
        }
    }
}

/// A start's wait for the vault, over every connection and request it makes for it.
pub(crate) struct VaultWait<'a> {
    health: &'a Health,
    serving: &'a watch::Sender<Serving>,
    since: tokio::time::Instant,
    told: bool,
}

impl<'a> VaultWait<'a> {
    pub(crate) fn new(health: &'a Health, serving: &'a watch::Sender<Serving>) -> Self {
        health.preflight_waiting(WAITING_FOR_VAULT, HarnessCause::VaultNotAnswering);
        Self {
            health,
            serving,
            since: tokio::time::Instant::now(),
            told: false,
        }
    }

    /// Begin another attempt. Health keeps the last failure until the vault has been away
    /// for a while again.
    pub(crate) fn again(&mut self) {
        self.since = tokio::time::Instant::now();
        self.told = false;
    }

    /// Run `asking`, which ends once the vault has answered. After [`VAULT_PATIENCE`]
    /// without an answer, also inside one request, health and the refusals name the wait.
    pub(crate) async fn during<T>(&mut self, asking: impl Future<Output = T>) -> T {
        tokio::pin!(asking);
        if !self.told {
            tokio::select! {
                biased;
                answered = &mut asking => return answered,
                _ = tokio::time::sleep_until(self.since + VAULT_PATIENCE) => {}
            }
            tracing::warn!(target: "lifecycle", "waiting for claustrum module secrets");
            self.health
                .preflight_waiting(WAITING_FOR_VAULT, HarnessCause::VaultNotAnswering);
            self.serving
                .send_replace(Serving::Refused(WAITING_FOR_VAULT.into()));
            self.told = true;
        }
        asking.await
    }

    pub(crate) fn answered(&mut self) {
        self.health.preflight_passed();
        self.serving.send_replace(Serving::Starting);
    }
}

/// `before`, `cause` and `after` as one sentence that the daemon relays as a health summary:
/// at most 200 characters, with no brackets, backticks or control characters. A `cause` that
/// is too long loses its end.
fn sentence(before: &str, cause: &str, after: &str) -> String {
    let room =
        HEALTH_SUMMARY_MAX_CHARS.saturating_sub(before.chars().count() + after.chars().count());
    let mut cause: String = cause
        .chars()
        .map(|c| match c {
            '{' | '[' => '(',
            '}' | ']' => ')',
            '`' => '\'',
            c if c.is_control() => ' ',
            c => c,
        })
        .collect();
    if cause.chars().count() > room {
        cause = cause.chars().take(room.saturating_sub(1)).collect();
        cause.push('…');
    }
    format!("{before}{cause}{after}")
}

/// What a person reads while the settings can't be used, for `error`.
fn settings_file_problem(error: &Error) -> Option<&FileProblem> {
    error.downcast_ref::<FileProblem>().or_else(|| {
        error
            .downcast_ref::<SettingsRefused>()
            .and_then(|refused| refused.file.as_ref())
    })
}

fn settings_sentence(error: &Error) -> String {
    let cause = match settings_file_problem(error) {
        // The setting first: it is what the person looks for, and what must not be cut off.
        Some(FileProblem { path, problem }) => {
            let name = path.file_name().unwrap_or(path.as_os_str());
            let name = name.to_string_lossy();
            if problem.pointer.is_empty() {
                format!("{name}: {}", problem.reason)
            } else {
                format!("{} in {name}: {}", problem.pointer, problem.reason)
            }
        }
        None => error.to_string(),
    };
    sentence(
        "Third-Party Harnesses can't use its settings: ",
        &cause,
        ". It starts by itself once this is corrected.",
    )
}

/// Whether SQLite says that the database itself is damaged, so that trying again can't help.
fn is_damaged(error: &Error) -> bool {
    error
        .downcast_ref::<StoreNotOpened>()
        .map(|store| &store.error)
        .or_else(|| error.downcast_ref())
        .is_some_and(StoreError::is_damaged)
        || error
            .downcast_ref::<rusqlite::Error>()
            .is_some_and(cortexkit_store::sqlite_error_is_damaged)
}

fn start_cause(error: &Error) -> HarnessCause {
    if is_damaged(error) {
        return HarnessCause::DatabaseDamaged;
    }
    if error.is::<RestoreCutOff>() {
        return HarnessCause::RestoreUnfinished;
    }
    if let Some(store) = error.downcast_ref::<StoreNotOpened>() {
        return match &store.error {
            StoreError::Io(error) if error.kind() == io::ErrorKind::PermissionDenied => {
                HarnessCause::FolderClosed {
                    folder: store.folder.display().to_string(),
                }
            }
            _ => HarnessCause::DataNotOpen,
        };
    }
    if error.is::<StoreError>() || error.is::<thalamus_high_water::Error>() {
        return HarnessCause::DataNotOpen;
    }
    HarnessCause::StartFailed
}

/// What a person reads while the module runs on its defaults, since its own rules refuse the
/// settings approved for this computer, for `reason`.
pub(super) fn approved_sentence(reason: &str) -> String {
    sentence(
        "Third-Party Harnesses runs on its defaults, because it can't use the approved settings: ",
        reason,
        ".",
    )
}

/// The same while it leaves out only what it can't use of them, for `reason`.
pub(super) fn partly_approved_sentence(reason: &str) -> String {
    sentence(
        "Third-Party Harnesses leaves out a part of the approved settings that this version can't use: ",
        reason,
        ".",
    )
}

/// What a person reads while the start can't go on, for `error`.
pub(crate) fn start_sentence(error: &Error) -> String {
    let text = error.to_string();
    let not_opened = error.downcast_ref::<StoreNotOpened>();
    let store_error = not_opened
        .map(|error| &error.error)
        .or_else(|| error.downcast_ref());
    let sqlite_error = error.downcast_ref::<rusqlite::Error>();
    let kind = if let Some(store_error) = store_error {
        match store_error {
            StoreError::Io(error) | StoreError::Lease(cortexkit_store::LeaseError::Io(error)) => {
                Some(error.kind())
            }
            _ => None,
        }
    } else if sqlite_error.is_some() {
        None
    } else {
        // Some startup checks still carry only the OS error number in their summary.
        error
            .downcast_ref::<io::Error>()
            .map(io::Error::kind)
            .or_else(|| os_error(&text).map(|error| error.kind()))
    };
    if matches!(
        kind,
        Some(io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded)
    ) || store_error.is_some_and(StoreError::is_storage_full)
        || sqlite_error.is_some_and(cortexkit_store::sqlite_error_is_storage_full)
    {
        return DISK_FULL.into();
    }
    if is_damaged(error) {
        return STORE_DAMAGED.into();
    }
    if error.is::<RestoreCutOff>() {
        return RESTORE_CUT_OFF.into();
    }
    if let Some(thalamus_high_water::Error::SidecarRead { source, .. }) = error.downcast_ref() {
        return sentence(
            "Third-Party Harnesses can't read store.high-water: ",
            &source.to_string(),
            ". It starts by itself once the file can be read.",
        );
    }
    if let Some(store) = not_opened {
        if matches!(
            store.error,
            StoreError::Lease(cortexkit_store::LeaseError::Held { .. })
        ) {
            return STORE_IN_USE.into();
        }
        if kind == Some(io::ErrorKind::PermissionDenied) {
            return sentence(
                "Your account can't open the data of Third-Party Harnesses. Give it the rights to the folder ",
                &store.folder.display().to_string(),
                ", and it starts by itself.",
            );
        }
    }
    sentence(
        "Third-Party Harnesses can't start: ",
        &text,
        ". It tries again by itself.",
    )
}

/// The operating system's error that `text` ends its account with, as `std` prints it:
/// `… (os error 28)`.
fn os_error(text: &str) -> Option<io::Error> {
    let (_, number) = text.rsplit_once("(os error ")?;
    let (number, _) = number.split_once(')')?;
    Some(io::Error::from_raw_os_error(number.parse().ok()?))
}

#[cfg(test)]
mod tests;
