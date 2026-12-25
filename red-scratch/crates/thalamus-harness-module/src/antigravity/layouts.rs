//! The step layouts of the agents that wrote this computer's chats.
//!
//! The agent stores a chat's steps as protobuf messages, and only its executable says what
//! their fields are ([`super::descriptor`]). A chat outlives that executable: the person
//! removes the agent or an update replaces it. So what the executable says is saved here the
//! first time it is loaded, before a chat is started with it, and a chat is read with it
//! from then on.
//!
//! One file for each executable, named by its SHA-256. Nothing deletes them: a recorded chat
//! may need any of them. They are Google's own descriptions, so they never go into a log, a
//! report or this repository.

use super::descriptor::{self, Decoder};
use crate::private_fs;
use crate::runner::Runner;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use sha2::{Digest, Sha256};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

const FOLDER: &str = "step-layouts";
const FORMAT: u32 = 1;
/// More than any agent describes, so a damaged file can't fill the memory.
const MAX_FILE: u64 = 64 * 1024 * 1024;

#[derive(Serialize, Deserialize)]
struct Saved {
    format: u32,
    /// The SHA-256 of `layout`'s bytes as they stand in the file.
    checksum: String,
    layout: Box<RawValue>,
}

#[derive(Serialize)]
struct Layout<'a> {
    executable_sha256: &'a str,
    version: &'a str,
    messages: &'a Decoder,
}

#[derive(Deserialize)]
struct SavedLayout {
    executable_sha256: String,
    messages: Decoder,
}

/// The folder of the saved layouts, in the folder of the agent's chats.
#[derive(Clone, Debug)]
pub(super) struct Layouts(PathBuf);

impl Layouts {
    /// `root` is the folder that holds a folder for each chat.
    pub fn new(root: &Path) -> Self {
        Self(root.join(FOLDER))
    }

    /// The layouts beside the chat whose step database is `journal`.
    pub fn beside(journal: &Path) -> Option<Self> {
        Some(Self::new(super::history::chat_folder(journal)?.parent()?))
    }

    fn file(&self, sha256: &str) -> Option<PathBuf> {
        // The name comes from a chat's record, so it has to be a hash and nothing else.
        (sha256.len() == 64 && sha256.bytes().all(|byte| byte.is_ascii_hexdigit()))
            .then(|| self.0.join(format!("{sha256}.json")))
    }

    /// The saved layout of executable `sha256`. A file that fails a check reads as absent:
    /// a wrong layout would show a chat's messages wrongly instead of refusing them.
    pub fn read(&self, sha256: &str) -> Option<Decoder> {
        let file = private_fs::open_regular(&self.file(sha256)?).ok()?;
        let mut bytes = Vec::new();
        file.take(MAX_FILE + 1).read_to_end(&mut bytes).ok()?;
        if bytes.len() as u64 > MAX_FILE {
            return None;
        }
        checked(&bytes, sha256)
    }

    /// Save what executable `sha256` describes, unless an intact file holds it already.
    pub fn save(&self, sha256: &str, version: &str, decoder: &Decoder) -> io::Result<()> {
        if self.read(sha256).is_some() {
            return Ok(());
        }
        let path = self
            .file(sha256)
            .ok_or_else(|| io::Error::other("the executable's hash isn't a SHA-256"))?;
        let layout = serde_json::value::to_raw_value(&Layout {
            executable_sha256: sha256,
            version,
            messages: decoder,
        })?;
        let bytes = serde_json::to_vec(&Saved {
            format: FORMAT,
            checksum: checksum(&layout),
            layout,
        })?;
        self.write(sha256, &path, &bytes)
    }

    /// The intact file of executable `sha256`, as it stands.
    pub fn text(&self, sha256: &str) -> Option<String> {
        self.read(sha256)?;
        std::fs::read_to_string(self.file(sha256)?).ok()
    }

    /// Save `text`, the file of executable `sha256` from another computer, unless an intact
    /// one is here. One that fails a check is refused.
    pub fn take(&self, sha256: &str, text: &str) -> Result<(), String> {
        if self.read(sha256).is_some() {
            return Ok(());
        }
        let path = self
            .file(sha256)
            .ok_or("a step layout isn't named by a hash")?;
        checked(text.as_bytes(), sha256).ok_or("a step layout is damaged")?;
        self.write(sha256, &path, text.as_bytes())
            .map_err(|error| format!("a step layout can't be saved: {error}"))
    }

    fn write(&self, sha256: &str, path: &Path, bytes: &[u8]) -> io::Result<()> {
        super::process::private_dir(&self.0)?;
        let partial = self
            .0
            .join(format!(".{sha256}-{}.tmp", uuid::Uuid::new_v4()));
        let written = private_fs::create_file(&partial).and_then(|mut file| {
            file.write_all(bytes)?;
            file.sync_all()?;
            drop(file);
            std::fs::rename(&partial, path)?;
            thalamus_harness::files::sync_dir(&self.0)
        });
        if written.is_err() {
            let _ = std::fs::remove_file(&partial);
        }
        written
    }

    /// [`Self::save`], for a caller that can go on without: the start of a chat isn't worth
    /// less because its layout couldn't be saved, and the next module start saves it again.
    pub fn save_or_warn(&self, sha256: &str, version: &str, decoder: &Decoder) {
        if let Err(error) = self.save(sha256, version, decoder) {
            tracing::warn!(target: "antigravity", version, %error,
                "the step layout of this Antigravity could not be saved, so its chats need the program to be read");
        }
    }
}

/// The layout that `bytes`, a saved file, hold for executable `sha256`, if they are intact.
fn checked(bytes: &[u8], sha256: &str) -> Option<Decoder> {
    let saved: Saved = serde_json::from_slice(bytes).ok()?;
    if saved.format != FORMAT || saved.checksum != checksum(&saved.layout) {
        return None;
    }
    let layout: SavedLayout = serde_json::from_str(saved.layout.get()).ok()?;
    (layout.executable_sha256 == sha256)
        .then_some(layout.messages)?
        .complete()
        .ok()
}

fn checksum(layout: &RawValue) -> String {
    format!("{:x}", Sha256::digest(layout.get()))
}

/// Save the layout of every executable a recorded chat names and that is still the one
/// recorded, on a thread of its own. This covers the chats of a build that saved none. An
/// executable whose layout is saved isn't read.
pub(crate) fn save_recorded(runner: &Arc<Runner>, data: &Path) {
    let runner = Arc::downgrade(runner);
    let layouts = Layouts::new(&data.join(super::HARNESS));
    std::thread::spawn(move || {
        // The runner is held for the query alone, so a stop doesn't wait for an executable.
        let Some(recorded) = runner
            .upgrade()
            .map(|runner| runner.recorded_step_executables())
        else {
            return;
        };
        let recorded = match recorded {
            Ok(recorded) => recorded,
            Err(error) => {
                tracing::warn!(target: "antigravity", %error, "the recorded chats' Antigravity versions can't be read");
                return;
            }
        };
        for (sha256, executable, version) in recorded {
            if layouts.read(&sha256).is_none() {
                // One that is gone or was replaced has nothing to save, which a read of its
                // chats says.
                let _ = descriptor::recorded(&executable, &version, &sha256, Some(&layouts));
            }
        }
    });
}

#[cfg(test)]
pub(crate) mod tests;
