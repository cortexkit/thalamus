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
    discard_undo_dir, sync_dir, write_marker, Fault, Refusal, Stayed, UndoFiles, UndoPhase,
    UndoSelection, CLOSED_HISTORY, EXTERNAL_UNDO_FILE, MOVED_ASIDE, PAYER_DIR, PLACING_FILE,
    REMOVALS_DIR, SIDECAR_FILE, STORE_FILE, SUBCOMMAND, UNDO_DIR,
};
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::{Component, Path, PathBuf};

mod extra;

#[cfg(test)]
mod extra_tests;

/// The folder inside an undo folder that holds the new files until they are in place.
pub(super) const INCOMING_DIR: &str = "incoming";
/// Present in an undo folder that the caller named in `restore.json`: it belongs to
/// the caller, so it is never deleted, and going back to it can answer that nothing
/// is left to do where one of our own undo folders refuses.
pub(super) const CALLER_FILE: &str = "CALLER";
const CALLER_FORMAT: &str = "restore-undo-caller/v1";
/// The format of the small file in the data directory that names a caller's undo
/// folder, so a start finds an interrupted exchange that lies outside `restore-undo/`.
const POINTER_FORMAT: &str = "restore-external-undo/v1";
/// What a finished exchange leaves in its undo folder.
pub(super) const PLACED_FILE: &str = "PLACED";
/// What an undo folder says once its files went back.
pub(super) const UNDONE_FILE: &str = "UNDONE";
/// The folder in a caller's undo folder for the files that an undo takes back: what the
/// module had after the restore. The caller keeps and deletes both together.
pub(super) const TAKEN_BACK_DIR: &str = "taken-back";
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
    /// Highest billing row number in the payer store that was placed. An undo only
    /// carries later rows back. Absent when the payer store stayed or was not tracked.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payer_seq: Option<i64>,
    /// What stayed with the data folder rather than the leaving store.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stayed: Vec<Stayed>,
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
            payer_seq: None,
            stayed: Vec::new(),
        }
    }

    /// Whether some files of the store stayed where they were.
    pub fn keeps_some(&self) -> bool {
        exchangeable().any(|name| !self.names.iter().any(|exchanged| exchanged == name))
    }

    fn source(&self, undo: &Path) -> PathBuf {
        match &self.takes_back {
            Some(earlier) => {
                let path = Path::new(earlier);
                if path.is_absolute() {
                    path.to_path_buf()
                } else {
                    undo.with_file_name(earlier)
                }
            }
            None => undo.join(INCOMING_DIR),
        }
    }

    /// Whether every rename happened. A placed name that is gone from its source was placed,
    /// also when the module has started since and removed or replaced it.
    pub(super) fn complete(&self, undo: &Path) -> bool {
        let source = self.source(undo);
        self.moved.iter().all(|name| present(&undo.join(name)))
            && self.placed.iter().all(|name| !present(&source.join(name)))
    }
}

/// Read the plan at `path`. Its names decide what is renamed, so validate all three lists.
pub(super) fn read(path: &Path) -> Result<Plan, Refusal> {
    let refused = |why: String| {
        Refusal::InterruptedInstall(format!("{} {why}; inspect it by hand", path.display()))
    };
    let bytes = fs::read(path)?;
    let plan: Plan = serde_json::from_slice(&bytes)
        .map_err(|error| refused(format!("can't be read by this version ({error})")))?;
    // An undo of a folder outside `restore-undo/` records that folder's absolute path;
    // an undo of one of our own records only its sibling's name.
    let earlier = plan.takes_back.as_deref().unwrap_or("earlier");
    let earlier = Path::new(earlier);
    let earlier_ok = earlier.file_name().is_some()
        && if earlier.is_absolute() {
            earlier.components().all(|part| {
                matches!(
                    part,
                    Component::RootDir | Component::Normal(_) | Component::Prefix(_)
                )
            })
        } else {
            earlier.components().count() == 1
        };
    if plan.format != FORMAT || !earlier_ok || !plan.valid_names() {
        return Err(refused("lists files this command never moves".into()));
    }
    Ok(plan)
}

/// Whether `folder` is one of our own undo folders directly inside `dir`'s
/// `restore-undo` directory.
pub(super) fn in_undo_root(dir: &Path, folder: &Path) -> bool {
    folder.parent().is_some_and(|parent| {
        match (parent.canonicalize(), dir.join(UNDO_DIR).canonicalize()) {
            (Ok(parent), Ok(root)) => parent == root,
            _ => false,
        }
    })
}

/// The plan of the finished exchange whose undo folder `undo` is. Refused by name for a folder
/// that is none, or whose files went back already.
pub(super) fn finished(dir: &Path, undo: &Path) -> Result<Plan, Refusal> {
    finished_checked(in_undo_root(dir, undo), undo)
}

/// Like [`finished`], for a caller-named undo folder outside `restore-undo/`.
pub(super) fn finished_external(undo: &Path) -> Result<Plan, Refusal> {
    finished_checked(true, undo)
}

fn finished_checked(ours: bool, undo: &Path) -> Result<Plan, Refusal> {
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
    place_undo(dir, undo, plan, fault, None)
}

pub(super) fn place_undo(
    dir: &Path,
    undo: &Path,
    plan: &Plan,
    fault: Fault,
    files: Option<UndoFiles>,
) -> Result<(), Refusal> {
    plan.check_paths(dir, undo)?;
    let bytes = serde_json::to_vec_pretty(plan).map_err(|e| Refusal::Io(e.to_string()))?;
    // Written before anything moves, so a crash in between is found by the next run.
    write_marker(undo, PLACING_FILE, &bytes)?;
    if let Some(files) = files {
        let leaving = plan.extra_moved();
        if let Err(why) = files(dir, UndoPhase::Prepare(&leaving)) {
            // No rename ran. Leave a failed marker removal for ordinary recovery.
            let rolled_back = fs::remove_file(undo.join(PLACING_FILE))
                .and_then(|()| sync_dir(undo))
                .is_ok();
            return Err(placement_failed(
                dir,
                undo,
                Some(files),
                why.to_string(),
                rolled_back,
            ));
        }
    }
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
            Err(placement_failed(
                dir,
                undo,
                files.filter(|_| rolled_back),
                detail,
                rolled_back,
            ))
        }
    }
}

fn placement_failed(
    dir: &Path,
    undo: &Path,
    repair: Option<UndoFiles>,
    mut detail: String,
    rolled_back: bool,
) -> Refusal {
    if rolled_back {
        discard_undo(dir, undo);
    }
    if let Some(repair) = repair {
        if let Err(why) = repair(dir, UndoPhase::RolledBack) {
            detail.push_str(&format!(
                "; could not repair the module's bookkeeping: {why}"
            ));
        }
    }
    Refusal::PlaceFailed {
        detail,
        rolled_back,
    }
}

fn exchange(dir: &Path, undo: &Path, plan: &Plan, fault: Fault) -> Result<(), String> {
    let source = plan.source(undo);
    let mut renames = 0;
    let mut rename = |from: &Path, to: &Path, name: &str| {
        extra::rename(from, to, name)
            .map_err(|e| format!("rename {} to {}: {e}", from.display(), to.display()))?;
        renames += 1;
        match fault {
            Fault::CrashAfterRename(count) if count == renames => Err(CRASHED.to_owned()),
            _ => Ok(()),
        }
    };
    let sync = |path: &Path| sync_dir(path).map_err(|e| e.to_string());
    for name in &plan.moved {
        rename(dir, undo, name)?;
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
        rename(&source, dir, name)?;
    }
    sync(&source)?;
    sync(dir)
}

/// Record that everything is in place. A failure here isn't one of the exchange: the next run
/// finds it complete and records it then.
pub(super) fn finish(undo: &Path, plan: &Plan) {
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
pub(super) fn put_back(dir: &Path, undo: &Path, plan: &Plan) -> std::io::Result<()> {
    plan.check_paths(dir, undo)
        .map_err(|why| std::io::Error::other(why.to_string()))?;
    let source = plan.source(undo);
    for name in plan.placed.iter().rev() {
        let (staged, live) = (source.join(name), dir.join(name));
        if !present(&staged) && present(&live) {
            extra::rename(dir, &source, name)?;
        }
    }
    for name in plan.moved.iter().rev() {
        if present(&undo.join(name)) {
            extra::rename(undo, dir, name)?;
        }
    }
    sync_dir(dir)?;
    sync_dir(&source)?;
    fs::remove_file(undo.join(PLACING_FILE))?;
    sync_dir(undo)
}

/// Discard an unfinished exchange's staging. A folder of our own is removed; one the
/// caller owns is only emptied, so the caller still finds its folder where it made it.
fn discard_undo(dir: &Path, undo: &Path) {
    if is_caller_undo(undo) {
        clean_incoming(undo);
        let _ = fs::remove_file(undo.join(CALLER_FILE));
        let _ = sync_dir(undo);
    } else {
        discard_undo_dir(dir, undo);
    }
}

/// Remove `incoming` from `folder` without touching anything else in it.
pub(super) fn clean_incoming(folder: &Path) {
    let _ = fs::remove_dir_all(folder.join(INCOMING_DIR));
    let _ = sync_dir(folder);
}

pub(super) fn is_caller_undo(folder: &Path) -> bool {
    folder.join(CALLER_FILE).is_file()
}

/// Write the marker that tells this folder apart from one of our own undo folders, in
/// a form the next version reads.
pub(super) fn write_caller(folder: &Path) -> Result<(), Refusal> {
    let bytes = serde_json::to_vec(&serde_json::json!({"format": CALLER_FORMAT}))
        .map_err(|error| Refusal::Io(error.to_string()))?;
    write_marker(folder, CALLER_FILE, &bytes)?;
    sync_dir(folder)?;
    Ok(())
}

/// Mark a caller's folder as already put back, so asking to go back to it again says
/// nothing is left to do.
pub(super) fn mark_caller_undone(folder: &Path, plan: &Plan) -> Result<(), Refusal> {
    write_caller(folder)?;
    let bytes = serde_json::to_vec(plan).map_err(|error| Refusal::Io(error.to_string()))?;
    write_marker(folder, UNDONE_FILE, &bytes)?;
    sync_dir(folder)?;
    Ok(())
}

#[derive(Serialize, Deserialize)]
struct Pointer {
    format: String,
    path: PathBuf,
}

pub(super) fn same_path(a: &Path, b: &Path) -> bool {
    match (a.canonicalize(), b.canonicalize()) {
        (Ok(a), Ok(b)) => a == b,
        _ => std::path::absolute(a).ok() == std::path::absolute(b).ok(),
    }
}

/// Record where a caller's undo folder lies, before the exchange's first rename.
pub(super) fn write_pointer(dir: &Path, folder: &Path) -> Result<(), Refusal> {
    let absolute = std::path::absolute(folder).unwrap_or_else(|_| folder.to_path_buf());
    let bytes = serde_json::to_vec(&Pointer {
        format: POINTER_FORMAT.into(),
        path: absolute,
    })
    .map_err(|error| Refusal::Io(error.to_string()))?;
    write_marker(dir, EXTERNAL_UNDO_FILE, &bytes)?;
    sync_dir(dir)?;
    Ok(())
}

/// `None` when there is no pointer file, otherwise the folder it names or why it can't be read.
pub(super) fn read_pointer(dir: &Path) -> Option<Result<PathBuf, String>> {
    let path = dir.join(EXTERNAL_UNDO_FILE);
    let bytes = match fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return None,
        Err(error) => return Some(Err(error.to_string())),
    };
    match serde_json::from_slice::<Pointer>(&bytes) {
        Ok(pointer) if pointer.format == POINTER_FORMAT => Some(Ok(pointer.path)),
        Ok(pointer) => Some(Err(format!("its format is {:?}", pointer.format))),
        Err(error) => Some(Err(error.to_string())),
    }
}

/// Remove the pointer file once no exchange it points at is half done. Best effort: a
/// leftover pointer naming a folder without `PLACING` doesn't hold a start.
pub(super) fn clear_pointer(dir: &Path) {
    let _ = fs::remove_file(dir.join(EXTERNAL_UNDO_FILE));
    let _ = sync_dir(dir);
}

pub(super) fn clear_pointer_for(dir: &Path, folder: &Path) {
    if let Some(Ok(named)) = read_pointer(dir) {
        if same_path(&named, folder) {
            clear_pointer(dir);
        }
    }
}

/// Log why a pointer whose folder is gone or unreadable holds a start, and what
/// settles it.
pub(super) fn note_lost_external(dir: &Path, named: &Path, detail: &str) {
    cortexkit_cli_output::errln!(
        "restore: {EXTERNAL_UNDO_FILE} names an undo folder {} that {detail}; store.db is {} in {} and files may be half exchanged; a new restore or an undo of a whole folder settles them",
        named.display(),
        if present(&dir.join(STORE_FILE)) {
            "present"
        } else {
            "missing"
        },
        dir.display()
    );
}

/// Whether `name` may be in a caller's undo folder that holds nothing of an exchange any
/// more: what an earlier placement and its undo leave there.
pub(super) fn is_left_over(name: &std::ffi::OsStr) -> bool {
    name == CALLER_FILE
        || name == UNDONE_FILE
        || name
            .to_str()
            .is_some_and(|name| name.starts_with(TAKEN_BACK_DIR))
}

/// A `taken-back` folder of `folder` that holds nothing yet. What an earlier undo put there
/// keeps its files under the next free name, since an undo throws nothing away.
pub(super) fn taken_back(folder: &Path) -> Result<PathBuf, Refusal> {
    let place = folder.join(TAKEN_BACK_DIR);
    if present(&place) {
        if fs::read_dir(&place)?.next().is_none() {
            return Ok(place);
        }
        let aside = (1u32..)
            .map(|n| folder.join(format!("{TAKEN_BACK_DIR}-{n}")))
            .find(|aside| !present(aside))
            .expect("an unbounded range always yields");
        fs::rename(&place, aside)?;
    }
    super::create_private_dir(&place)?;
    sync_dir(folder)?;
    Ok(place)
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
    if let Some(undo) = interrupted(dir).first() {
        return Err(Refusal::InterruptedInstall(format!(
            "an earlier placement stopped part-way ({}); placing the backup finishes it or takes it back first",
            undo.display()
        )));
    }
    match read_pointer(dir) {
        Some(Ok(named)) if present(&named.join(PLACING_FILE)) => {
            Err(Refusal::InterruptedInstall(format!(
                "an earlier placement stopped part-way ({}); placing the backup finishes it or takes it back first",
                named.display()
            )))
        }
        _ => Ok(()),
    }
}

/// Finish each exchange that stopped after its last rename, and undo every other one. Runs
/// under the lease. Answers the finished ones, with their undo folders. Skips `except`
/// when a caller is handling that very folder itself.
pub(super) fn recover(
    binary: &str,
    dir: &Path,
    except: Option<&Path>,
) -> Result<Vec<(PathBuf, Plan)>, Refusal> {
    let mut completed = Vec::new();
    for undo in interrupted(dir) {
        if except.is_some_and(|skip| same_path(&undo, skip)) {
            continue;
        }
        let plan = read(&undo.join(PLACING_FILE))?;
        plan.check_paths(dir, &undo)?;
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
        cortexkit_cli_output::errln!(
            "{binary} {SUBCOMMAND}: an earlier install stopped part-way; put {} back from {}",
            if back.is_empty() {
                "nothing".to_string()
            } else {
                back.join(", ")
            },
            undo.display()
        );
        discard_undo(dir, &undo);
    }

    recover_external_pointer(binary, dir, except, &mut completed)?;
    Ok(completed)
}

/// Settle the caller-named folder the pointer file in `dir` points at, when it is one
/// that has not been handled yet. A folder that is gone or unreadable keeps its pointer
/// until a new placement puts a whole set of files in `dir`.
fn recover_external_pointer(
    binary: &str,
    dir: &Path,
    except: Option<&Path>,
    completed: &mut Vec<(PathBuf, Plan)>,
) -> Result<(), Refusal> {
    let Some(found) = read_pointer(dir) else {
        return Ok(());
    };
    let external = match found {
        Ok(path) => path,
        Err(why) => {
            cortexkit_cli_output::errln!(
                "{binary} {SUBCOMMAND}: {} cannot be read ({why}); a new restore or undo clears it once it places a whole set",
                dir.join(EXTERNAL_UNDO_FILE).display()
            );
            return Ok(());
        }
    };
    if except.is_some_and(|skip| same_path(&external, skip)) {
        return Ok(());
    }
    if present(&external.join(PLACING_FILE)) {
        let plan = read(&external.join(PLACING_FILE))?;
        plan.check_paths(dir, &external)?;
        if plan.complete(&external) {
            finish(&external, &plan);
            completed.push((external, plan));
        } else {
            // The old files are whole in the data directory again; the staged new
            // files left in `incoming` are not needed, and the caller's folder stays.
            put_back(dir, &external, &plan)?;
            clean_incoming(&external);
            cortexkit_cli_output::errln!(
                "{binary} {SUBCOMMAND}: an earlier install into {} stopped part-way; put the previous files back",
                dir.display()
            );
        }
        clear_pointer(dir);
        return Ok(());
    }
    match fs::metadata(&external) {
        Ok(meta) if meta.is_dir() => {
            // `PLACING` is written before the first rename, so a folder without it
            // either never moved anything or finished.
            clean_incoming(&external);
            clear_pointer(dir);
        }
        Ok(_) => {
            note_lost_external(dir, &external, "is not a folder");
        }
        Err(error) => {
            note_lost_external(dir, &external, &format!("cannot be read ({error})"));
        }
    }
    Ok(())
}
