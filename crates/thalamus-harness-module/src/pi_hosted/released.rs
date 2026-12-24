//! Listed heads whose chat was released, by its owner or by its retention policy.
//!
//! Releasing a chat erases what the module holds of it. A listed head's session file isn't
//! part of that: it belongs to the person who listed the head, and stays as it is. So does
//! the listing. The head's Pi is stopped through its holder, and isn't started again while
//! the chat stays released: its attach would be refused, and Pi would shut down and be
//! started over and over. Once the chat's owner adopts it again, its Pi starts and attaches
//! as at the head's first start, and the chat goes on as a new incarnation read from the
//! session file.
//!
//! Whether a chat was released is read from the runner's own record of it. Only two things
//! are kept here, in memory: that a head is to stop before the runner erases its record, and
//! that an owner has asked for a released head again. A module restart may forget both,
//! since the runner tries an unfinished release again and the owner its adoption.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard};

use super::HeadRecord;

/// The file beside the head records naming the heads that aren't started because their chat
/// was released, for `pi-head list`, which reads no store. Its name starts with a dot, so
/// it is never read as a head's record.
const RELEASED: &str = ".released.json";

#[derive(Default)]
struct Asked {
    /// Sessions whose Pi is to stop for good, by runner reference.
    stopping: BTreeSet<String>,
    /// Released sessions an owner adopts again, by runner reference.
    adopting: BTreeSet<String>,
}

/// What the runner has asked of listed heads since the module started.
#[derive(Default)]
pub(crate) struct Releases {
    asked: Mutex<Asked>,
    /// Wakes the supervisor, which otherwise looks at the listing every few seconds.
    changed: tokio::sync::Notify,
}

impl Releases {
    fn asked(&self) -> MutexGuard<'_, Asked> {
        self.asked.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// The chat `reference` is being released: its head is to stop, and stay stopped.
    pub(crate) fn stop(&self, reference: &str) {
        let mut asked = self.asked();
        asked.adopting.remove(reference);
        asked.stopping.insert(reference.to_owned());
        drop(asked);
        self.changed.notify_one();
    }

    /// The owner of the released chat `reference` adopts it again: its head may start.
    pub(crate) fn adopt(&self, reference: &str) {
        let mut asked = self.asked();
        asked.stopping.remove(reference);
        asked.adopting.insert(reference.to_owned());
        drop(asked);
        self.changed.notify_one();
    }

    /// Whether an owner has asked for the released chat `reference` again.
    pub(crate) fn adopting(&self, reference: &str) -> bool {
        self.asked().adopting.contains(reference)
    }

    /// Whether the head of `reference` must not run, `erased` being whether the runner has
    /// erased the chat's records.
    fn holds(&self, reference: &str, erased: bool) -> bool {
        let asked = self.asked();
        asked.stopping.contains(reference) || (erased && !asked.adopting.contains(reference))
    }

    #[cfg(any(unix, windows))]
    pub(crate) async fn changed(&self) {
        self.changed.notified().await;
    }
}

/// The runner's reference of the chat in the listed session file `file`.
pub(crate) fn reference(file: &Path) -> Option<String> {
    let header = thalamus_harness_pi::session_file::read_header(file)?;
    Some(cortexkit_role_llm_runner::session_ref(
        &cortexkit_role_llm_runner::SessionIdentity {
            runner: crate::MODULE_ID,
            harness: crate::pi_head::HARNESS,
            session: header["id"].as_str()?,
        },
    ))
}

/// Take the heads whose chat was released out of `listed`. Answers them, by name.
pub(crate) fn exclude(
    listed: &mut BTreeMap<String, HeadRecord>,
    releases: &Releases,
    erased: impl Fn(&str) -> bool,
) -> BTreeMap<String, PathBuf> {
    let mut released = BTreeMap::new();
    listed.retain(|name, head| {
        let held = reference(&head.session_file)
            .is_some_and(|reference| releases.holds(&reference, erased(&reference)));
        if held {
            released.insert(name.clone(), head.session_file.clone());
        }
        !held
    });
    released
}

/// What the person who listed released head `name` can do about it.
pub(crate) fn hint(name: &str) -> String {
    format!(
        "the chat of listed Pi head {name} was released, so its Pi isn't started; its session file is kept. Remove the listing with `ck-thalamus-harness pi-head remove --data <module data folder> --name {name}`"
    )
}

/// Keep the released heads of the listing folder `folder` for `pi-head list`.
pub(crate) fn save(folder: &Path, released: &BTreeMap<String, PathBuf>) -> Result<(), String> {
    let path = folder.join(RELEASED);
    if released.is_empty() {
        return match std::fs::remove_file(&path) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                Err(format!("removing {}: {error}", path.display()))
            }
            _ => Ok(()),
        };
    }
    let bytes = serde_json::to_vec_pretty(released).map_err(|error| error.to_string())?;
    super::write_private(
        &path,
        &folder.join(format!("{RELEASED}.{}", std::process::id())),
        &bytes,
    )
}

/// The heads of `folder` a running module last left stopped because their chat was
/// released, of those still listed on the same session file in `records`.
pub(crate) fn saved(folder: &Path, records: &BTreeMap<String, HeadRecord>) -> Vec<String> {
    let Ok(bytes) = std::fs::read(folder.join(RELEASED)) else {
        return Vec::new();
    };
    serde_json::from_slice::<BTreeMap<String, PathBuf>>(&bytes)
        .unwrap_or_default()
        .into_iter()
        .filter(|(name, file)| {
            records
                .get(name)
                .is_some_and(|record| &record.session_file == file)
        })
        .map(|(name, _)| name)
        .collect()
}

#[cfg(all(test, unix))]
mod tests;
