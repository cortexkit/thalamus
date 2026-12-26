//! Exchange files of the live directory for others, so that a crash at any point is
//! finished or undone by the next run.
//!
//! Every exchange has an undo folder of its own. A `PLACING` file in it says, before the
//! first rename, which names leave the directory and which ones take their place. Once
//! everything is in place it is renamed to `PLACED` and stays: it says what a way back has
//! to exchange. The way back is an exchange itself, whose new files are those that the undo
//! folder holds. That folder's `PLACED` then becomes `UNDONE`, since it holds nothing any
//! more.

use super::{
    discard_undo_dir, sync_dir, write_marker, Fault, Refusal, CLOSED_HISTORY, MOVED_ASIDE,
    PAYER_DIR, PLACING_FILE, REMOVALS_DIR, SIDECAR_FILE, STORE_FILE, SUBCOMMAND, UNDO_DIR,
};
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::{Path, PathBuf};

/// The folder inside an undo folder that holds the new files until they are in place.
pub(super) const INCOMING_DIR: &str = "incoming";
/// What a finished exchange leaves in its undo folder.
const PLACED_FILE: &str = "PLACED";
/// What an undo folder says once its files went back.
const UNDONE_FILE: &str = "UNDONE";
const FORMAT: &str = "restore-undo/v1";

/// Everything in the live directory that belongs to the store and may be exchanged.
pub(super) fn exchangeable() -> impl Iterator<Item = &'static str> {
    MOVED_ASIDE
        .into_iter()
        .chain([SIDECAR_FILE, REMOVALS_DIR, CLOSED_HISTORY, PAYER_DIR])
}

pub(super) fn present(path: &Path) -> bool {
    path.symlink_metadata().is_ok()
}

/// One exchange, as its undo folder records it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Plan {
    format: String,
    /// Every name that a way back decides about: the exchanged ones, and those that weren't
    /// there before. What the module writes there afterwards belongs to the new store.
    pub names: Vec<String>,
    /// The names that move from the live directory into the undo folder.
    pub moved: Vec<String>,
    /// The names that then move into the live directory, the store last: a visible store has
    /// everything that belongs to it.
    pub placed: Vec<String>,
    /// The undo folder whose files these are, for a way back.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub takes_back: Option<String>,
    /// The id of the store whose sidecar, removals journal and payer store stayed where they
    /// are, when they did: the exchange was between two states of that store.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kept_for: Option<String>,
}

impl Plan {
    /// Exchange the names in `leaving` that are there now for those that `source` holds.
    pub fn new(dir: &Path, leaving: &[&str], source: &Path, takes_back: Option<String>) -> Self {
        let owned = |names: Vec<&str>| names.into_iter().map(str::to_owned).collect();
        // The order of `exchangeable` starts with the store, so it comes last here.
        let mut placed: Vec<&str> = exchangeable()
            .filter(|name| present(&source.join(name)))
            .collect();
        placed.reverse();
        Self {
            format: FORMAT.into(),
            names: owned(
                exchangeable()
                    .filter(|name| {
                        leaving.contains(name) || placed.contains(name) || !present(&dir.join(name))
                    })
                    .collect(),
            ),
            moved: owned(
                exchangeable()
                    .filter(|name| leaving.contains(name) && present(&dir.join(name)))
                    .collect(),
            ),
            placed: owned(placed),
            takes_back,
            kept_for: None,
        }
    }

    /// Whether some files of the store stayed where they were.
    pub fn keeps_some(&self) -> bool {
        exchangeable().any(|name| !self.names.iter().any(|exchanged| exchanged == name))
    }

    fn source(&self, undo: &Path) -> PathBuf {
        match &self.takes_back {
            Some(earlier) => undo.with_file_name(earlier),
            None => undo.join(INCOMING_DIR),
        }
    }

    /// Whether every rename happened. A placed name that is gone from its source was placed,
    /// also when the module has started since and removed or replaced it.
    fn complete(&self, undo: &Path) -> bool {
        let source = self.source(undo);
        self.moved.iter().all(|name| present(&undo.join(name)))
            && self.placed.iter().all(|name| !present(&source.join(name)))
    }
}

/// Read the plan at `path`. Its names decide what is renamed, so one that this command never
/// writes is refused.
fn read(path: &Path) -> Result<Plan, Refusal> {
    let refused = |why: String| {
        Refusal::InterruptedInstall(format!("{} {why}; inspect it by hand", path.display()))
    };
    let bytes = fs::read(path)?;
    let plan: Plan = serde_json::from_slice(&bytes)
        .map_err(|error| refused(format!("can't be read by this version ({error})")))?;
    let known = |name: &String| exchangeable().any(|known| known == name);
    let earlier = plan.takes_back.as_deref().unwrap_or("earlier");
    if plan.format != FORMAT
        || !plan.names.iter().all(known)
        || !plan.moved.iter().all(known)
        || !plan.placed.iter().all(known)
        || Path::new(earlier).components().count() != 1
        || Path::new(earlier).file_name().is_none()
    {
        return Err(refused("lists files this command never moves".into()));
    }
    Ok(plan)
}

/// The plan of the finished exchange whose undo folder `undo` is. Refused by name for a folder
/// that is none, or whose files went back already.
pub(super) fn finished(dir: &Path, undo: &Path) -> Result<Plan, Refusal> {
    let ours = undo.parent().is_some_and(|parent| {
        match (parent.canonicalize(), dir.join(UNDO_DIR).canonicalize()) {
            (Ok(parent), Ok(root)) => parent == root,
            _ => false,
        }
    });
    if !ours || !undo.is_dir() {
        return Err(Refusal::UndoFolderUnknown(undo.into()));
    }
    if undo.join(UNDONE_FILE).exists() {
        return Err(Refusal::UndoFolderUsed(undo.into()));
    }
    let record = undo.join(PLACED_FILE);
    if !record.exists() {
        return Err(Refusal::UndoFolderUnknown(undo.into()));
    }
    let plan = read(&record)?;
    match plan.moved.iter().find(|name| !present(&undo.join(name))) {
        Some(missing) => Err(Refusal::UndoFolderIncomplete {
            folder: undo.into(),
            missing: missing.clone(),
        }),
        None => Ok(plan),
    }
}

/// The detail of an injected crash, which skips the way back that a real failure takes.
const CRASHED: &str = "injected crash";

/// Carry `plan` out. A failure puts everything back; `rolled_back` says whether that worked.
pub(super) fn place(dir: &Path, undo: &Path, plan: &Plan, fault: Fault) -> Result<(), Refusal> {
    let bytes = serde_json::to_vec_pretty(plan).map_err(|e| Refusal::Io(e.to_string()))?;
    // Written before anything moves, so a crash in between is found by the next run.
    write_marker(undo, PLACING_FILE, &bytes)?;
    match exchange(dir, undo, plan, fault) {
        Ok(()) => {
            finish(undo, plan);
            Ok(())
        }
        Err(detail) if detail == CRASHED => Err(Refusal::PlaceFailed {
            detail,
            rolled_back: false,
        }),
        Err(detail) => {
            let rolled_back = put_back(dir, undo, plan).is_ok();
            if rolled_back {
                discard_undo_dir(dir, undo);
            }
            Err(Refusal::PlaceFailed {
                detail,
                rolled_back,
            })
        }
    }
}

fn exchange(dir: &Path, undo: &Path, plan: &Plan, fault: Fault) -> Result<(), String> {
    let source = plan.source(undo);
    let mut renames = 0;
    let mut rename = |from: PathBuf, to: PathBuf| {
        fs::rename(&from, &to)
            .map_err(|e| format!("rename {} to {}: {e}", from.display(), to.display()))?;
        renames += 1;
        match fault {
            Fault::CrashAfterRename(count) if count == renames => Err(CRASHED.to_owned()),
            _ => Ok(()),
        }
    };
    let sync = |path: &Path| sync_dir(path).map_err(|e| e.to_string());
    for name in &plan.moved {
        rename(dir.join(name), undo.join(name))?;
    }
    sync(dir)?;
    sync(undo)?;
    match fault {
        Fault::FailAfterUndo => return Err("injected failure after the undo move".into()),
        Fault::CrashAfterUndo => return Err(CRASHED.into()),
        _ => {}
    }
    for name in &plan.placed {
        if name == STORE_FILE {
            // What belongs to the store is durable before the store itself appears.
            sync(dir)?;
            match fault {
                Fault::FailBeforeStore => return Err("injected failure before the store".into()),
                Fault::CrashBeforeStore => return Err(CRASHED.into()),
                _ => {}
            }
        }
        rename(source.join(name), dir.join(name))?;
    }
    sync(&source)?;
    sync(dir)
}

/// Record that everything is in place. A failure here isn't one of the exchange: the next run
/// finds it complete and records it then.
fn finish(undo: &Path, plan: &Plan) {
    if plan.takes_back.is_some() {
        let earlier = plan.source(undo);
        let _ = fs::rename(earlier.join(PLACED_FILE), earlier.join(UNDONE_FILE));
        let _ = sync_dir(&earlier);
    }
    let _ = fs::rename(undo.join(PLACING_FILE), undo.join(PLACED_FILE));
    let _ = fs::remove_dir_all(undo.join(INCOMING_DIR));
    let _ = sync_dir(undo);
}

/// Take the new files out again and put the old ones back, the last rename first.
fn put_back(dir: &Path, undo: &Path, plan: &Plan) -> std::io::Result<()> {
    let source = plan.source(undo);
    for name in plan.placed.iter().rev() {
        let (staged, live) = (source.join(name), dir.join(name));
        if !present(&staged) && present(&live) {
            fs::rename(live, staged)?;
        }
    }
    for name in plan.moved.iter().rev() {
        if present(&undo.join(name)) {
            fs::rename(undo.join(name), dir.join(name))?;
        }
    }
    sync_dir(dir)?;
    sync_dir(&source)?;
    fs::remove_file(undo.join(PLACING_FILE))?;
    sync_dir(undo)
}

/// The undo folders of exchanges that stopped part-way, oldest first.
pub(super) fn interrupted(dir: &Path) -> Vec<PathBuf> {
    let mut found: Vec<PathBuf> = fs::read_dir(dir.join(UNDO_DIR))
        .into_iter()
        .flatten()
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| path.join(PLACING_FILE).exists())
        .collect();
    found.sort();
    found
}

/// Refuse if an exchange stopped part-way, for a trial run, which may not settle it.
pub(super) fn refuse_interrupted(dir: &Path) -> Result<(), Refusal> {
    match interrupted(dir).first() {
        Some(undo) => Err(Refusal::InterruptedInstall(format!(
            "an earlier placement stopped part-way ({}); placing the backup finishes it or takes it back first",
            undo.display()
        ))),
        None => Ok(()),
    }
}

/// Finish each exchange that stopped after its last rename, and undo every other one. Runs
/// under the lease. Answers the finished ones, with their undo folders.
pub(super) fn recover(binary: &str, dir: &Path) -> Result<Vec<(PathBuf, Plan)>, Refusal> {
    let mut completed = Vec::new();
    for undo in interrupted(dir) {
        let plan = read(&undo.join(PLACING_FILE))?;
        if plan.complete(&undo) {
            finish(&undo, &plan);
            completed.push((undo, plan));
            continue;
        }
        let source = plan.source(&undo);
        // The module started in between and made the file anew, say.
        let clash = plan.moved.iter().find(|name| {
            let placed = plan.placed.contains(name) && !present(&source.join(name));
            present(&undo.join(name)) && present(&dir.join(name)) && !placed
        });
        if let Some(clash) = clash {
            return Err(Refusal::InterruptedInstall(format!(
                "an earlier install stopped part-way and {clash} now exists both in {} and in {}; \
                 something recreated it, so decide by hand which one to keep",
                dir.display(),
                undo.display()
            )));
        }
        let back: Vec<&str> = plan
            .moved
            .iter()
            .map(String::as_str)
            .filter(|name| present(&undo.join(name)))
            .collect();
        put_back(dir, &undo, &plan)?;
        eprintln!(
            "{binary} {SUBCOMMAND}: an earlier install stopped part-way; put {} back from {}",
            if back.is_empty() {
                "nothing".to_string()
            } else {
                back.join(", ")
            },
            undo.display()
        );
        discard_undo_dir(dir, &undo);
    }
    Ok(completed)
}
