//! `restore <folder>`: take a backup's folder into use, and `restore --undo <folder>`: go
//! back. The names, the flags and the JSON answer are the same for every module, since the
//! backup service calls them.
//!
//! The backup service restores each entry of a module's catalog into the folder and
//! describes them in `restore.json`. A folder without that file has one folder for each
//! entry, named after it.

use super::{Backup, Fault, Module, Placed, Refusal, Request, Seen, STORE_FILE};
use cortexkit_cli_output::{errln, outln, write_all};
use serde::Deserialize;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashSet};
use std::ffi::OsString;
use std::fs;
use std::io::{self, Read};
use std::path::{Component, Path, PathBuf};

pub const RESTORE: &str = "restore";
const DESCRIPTION_FILE: &str = "restore.json";
const DESCRIPTION_FORMAT: &str = "engram-restore/v1";
/// How deep below an entry's folder its database may lie.
const DEEPEST: usize = 8;
/// Largest `restore.json` read (1 MiB).
const MAX_DESCRIPTION_BYTES: usize = 1024 * 1024;
const MAX_ENTRIES: usize = 4096;

/// The ids of a module's entries in the backup catalog, and what it can read.
#[derive(Debug, Clone, Copy)]
pub struct Entries<'a> {
    pub store: &'a str,
    pub removals: &'a str,
    pub closed_history: &'a str,
    pub payer: &'a str,
    /// Highest format number this program reads for a name declared under `stores`
    /// or `formats` in its release manifest, `None` for a name it doesn't know.
    pub formats: fn(&str) -> Option<u64>,
}

/// `restore.json`, as far as it is needed. Members that aren't named here are the backup
/// service's own and are passed over.
#[derive(Debug, Deserialize)]
struct Description {
    format: String,
    #[serde(default)]
    module: Option<String>,
    #[serde(default)]
    computer: Option<Computer>,
    #[serde(default, rename = "this_computer")]
    _this_computer: Option<bool>,
    /// The caller's own empty folder for this restore's undo files.
    #[serde(default)]
    undo: Option<String>,
    /// Required member: a description without `entries` is refused.
    entries: Vec<Entry>,
}

#[derive(Debug, Default, Deserialize)]
struct Computer {
    #[serde(default)]
    name: Option<String>,
}

#[derive(Debug, Deserialize)]
struct Entry {
    id: String,
    path: String,
    /// What the entry becomes in the data folder: `file` for a folder with one file of any
    /// name, `folder` for a folder with everything in it. Older descriptions don't say.
    #[serde(default)]
    to_is: Option<String>,
    #[serde(default)]
    formats: Option<BTreeMap<String, u64>>,
    #[serde(default)]
    digest: Option<String>,
}

/// A backup's folder, with what this module needs of it.
#[derive(Debug)]
struct Located {
    store: PathBuf,
    backup: Backup,
    computer: Option<String>,
    missing_closed_history: Option<PathBuf>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Asked {
    TakeOver {
        folder: PathBuf,
        replace: bool,
        check: bool,
    },
    Undo(PathBuf),
    Here,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Parsed {
    asked: Asked,
    into: PathBuf,
    /// The restore run of the service that this call belongs to. Without one it is a
    /// restore by hand.
    run: Option<String>,
}

fn parse(args: Vec<OsString>, default_dir: &Path) -> Result<Parsed, Refusal> {
    fn usage<T>(why: &str) -> Result<T, Refusal> {
        Err(Refusal::Usage(why.into()))
    }
    let (mut folder, mut undo, mut into, mut run) = (None, None, None, None);
    let (mut check, mut replace, mut json, mut here) = (false, false, false, false);
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        let text = arg.to_string_lossy().into_owned();
        let once = |seen: &mut bool| match std::mem::replace(seen, true) {
            true => usage(&format!("{text} given twice")),
            false => Ok(()),
        };
        match text.as_str() {
            "--check" => once(&mut check)?,
            "--replace" => once(&mut replace)?,
            "--json" => once(&mut json)?,
            "--here" => once(&mut here)?,
            "--run" => {
                let Some(value) = args.next().filter(|value| !value.is_empty()) else {
                    return usage("--run needs an id");
                };
                let value: String = value.to_string_lossy().into_owned();
                if run.replace(value).is_some() {
                    return usage("--run given twice");
                }
            }
            "--undo" | "--into" => {
                let Some(value) = args.next().filter(|value| !value.is_empty()) else {
                    return usage(&format!("{text} needs a folder"));
                };
                let slot = if text == "--undo" {
                    &mut undo
                } else {
                    &mut into
                };
                if slot.replace(PathBuf::from(value)).is_some() {
                    return usage(&format!("{text} given twice"));
                }
            }
            _ if text.starts_with('-') => return usage(&format!("unknown argument: {text}")),
            _ => {
                if folder.replace(PathBuf::from(arg)).is_some() {
                    return usage("expected exactly one folder");
                }
            }
        }
    }
    let asked = if here {
        if folder.is_some() || undo.is_some() || check || replace {
            return usage("--here takes no backup or undo folder, --check or --replace");
        }
        Asked::Here
    } else {
        match (folder, undo) {
            (Some(folder), None) => Asked::TakeOver {
                folder,
                replace,
                check,
            },
            (None, Some(folder)) if !check && !replace => Asked::Undo(folder),
            (None, Some(_)) => return usage("--undo goes with neither --check nor --replace"),
            (Some(_), Some(_)) => return usage("--undo takes the undo folder and no other"),
            (None, None) => return usage("the backup's folder is required"),
        }
    };
    if run.is_some() && into.is_some() {
        return usage("--into goes only with a restore by hand; a run says where the data lies");
    }
    if run.is_some() && matches!(asked, Asked::TakeOver { replace: true, .. }) {
        return usage("--replace goes only with a restore by hand");
    }
    Ok(Parsed {
        asked,
        into: into.unwrap_or_else(|| default_dir.to_path_buf()),
        run,
    })
}

/// Run `restore` with the arguments after its name. Answers the exit code: 0 when it
/// answered `placed`, `would_place`, `undone` or `nothing`, 1 when it refused, 2 for a
/// wrong call (whose reason goes to standard error with no answer line).
pub fn run(
    module: &Module<'_>,
    entries: &Entries<'_>,
    usage: &str,
    args: impl IntoIterator<Item = OsString>,
    marker: impl FnOnce(&Path) -> Result<Option<Vec<u8>>, Refusal>,
) -> i32 {
    let args: Vec<OsString> = args.into_iter().collect();
    let as_json = args.iter().any(|arg| arg == "--json");
    let mut seen = Seen::default();
    let mut parsed = match parse(args, &module.default_dir) {
        Ok(parsed) => parsed,
        Err(refusal) => {
            errln!(
                "{} {RESTORE}: refused: {}: {refusal}",
                module.binary,
                refusal.code()
            );
            errln!("{usage}");
            return 2;
        }
    };
    // The undo folder of the service's step, which counts and not the document's.
    let mut undo_of_run = None;
    let mut may_replace = false;
    let mut step_of_run = None;
    if let Some(run) = &parsed.run {
        match super::service_run::allowed(module, run, &parsed.asked) {
            Ok(allowed) => {
                step_of_run = Some(allowed.clone());
                if let Some(data) = allowed.data {
                    parsed.into = data;
                }
                undo_of_run = allowed.undo;
                may_replace = allowed.unreadable_confirmed;
            }
            Err(refusal) => {
                let result = refused(module, &refusal, &seen, true, as_json);
                return output_status(module, 1, result);
            }
        }
    }
    // Copying takes minutes, and `ck` can be gone by then: the service may have ended the run or
    // gone on to another step. So it is asked once more before the first file moves.
    let still_allowed = || match (&parsed.run, &step_of_run) {
        (Some(run), Some(before)) => {
            let now = super::service_run::allowed(module, run, &parsed.asked)?;
            if now == *before {
                Ok(())
            } else {
                Err(Refusal::RunUnknown(
                    "the run's step changed while the files were copied".into(),
                ))
            }
        }
        _ => Ok(()),
    };
    let confirming = Module {
        confirm: Some(&still_allowed),
        ..module.clone()
    };
    let (reporter, progress_error) = if as_json {
        let (reporter, error) = super::progress::json_lines();
        (reporter, Some(error))
    } else {
        (super::progress::silent(), None)
    };
    enum Outcome {
        Placed(Option<Placed>, bool),
        Nothing,
    }
    let mut computer = None;
    let result = (|| {
        if matches!(parsed.asked, Asked::Here) {
            let live = parsed.into.join(super::STORE_FILE);
            if super::placing::present(&live) {
                let read = || -> Result<(), String> {
                    let here = super::here_store::open(&live)?;
                    let failed = |error: rusqlite::Error| error.to_string();
                    super::namespace_versions(&here.db).map_err(failed)?;
                    if let Some(chats) = module.chats {
                        chats(&here.db, false).map_err(failed)?;
                    }
                    Ok(())
                };
                if let Err(error) = read() {
                    errln!(
                        "{} {RESTORE}: the store here can't be read: {error}",
                        module.binary
                    );
                    seen.unreadable = true;
                }
            }
            super::check_payer_here(module, &parsed.into)?;
            seen.here_now = (!seen.unreadable).then_some(0);
            return Ok(Outcome::Nothing);
        }
        // Before anything is read or opened: a surviving host may write to these files.
        if let Some(check) = module.check_placement {
            check(&parsed.into)?;
        }
        match &parsed.asked {
            Asked::Here => unreachable!(),
            Asked::Undo(folder) => super::undo(
                &confirming,
                &parsed.into,
                folder,
                &mut seen,
                Fault::None,
                &reporter,
            )
            .map(|outcome| match outcome {
                super::UndoOutcome::Undone(placed) => Outcome::Placed(Some(placed), true),
                super::UndoOutcome::Nothing => Outcome::Nothing,
            }),
            Asked::TakeOver {
                folder,
                replace,
                check,
            } => {
                let mut located = locate(module, entries, folder)?;
                if let Some(path) = &located.missing_closed_history {
                    errln!(
                        "{} restore: the backup names {}, but it has no folder there; the {} folder in the data directory stays as it is",
                        module.binary,
                        path.display(),
                        super::CLOSED_HISTORY
                    );
                }
                computer = located.computer.take();
                located.backup.replace = *replace || may_replace;
                located.backup.check = *check;
                if undo_of_run.is_some() {
                    located.backup.undo_dir = undo_of_run.take();
                }
                let request = Request {
                    scratch: located.store,
                    into: parsed.into.clone(),
                };
                super::restore(
                    &confirming,
                    &request,
                    &located.backup,
                    &mut seen,
                    Fault::None,
                    &reporter,
                    marker,
                )
                .map(|placed| Outcome::Placed(placed, false))
            }
        }
    })();
    let progress = progress_error.and_then(|take| take()).map_or(Ok(()), Err);
    let (status, written) = match result {
        Ok(Outcome::Placed(placed, undone)) => (
            0,
            progress
                .and_then(|()| answered(module, placed.as_ref(), undone, &seen, computer, as_json)),
        ),
        Ok(Outcome::Nothing) => (
            0,
            progress.and_then(|()| {
                answered_nothing(&seen, as_json, matches!(parsed.asked, Asked::Here))
            }),
        ),
        Err(refusal) => {
            seen.unreadable |= matches!(refusal, Refusal::HereUnreadable(_));
            let answer = refused(
                module,
                &refusal,
                &seen,
                parsed.run.is_some(),
                as_json && progress.is_ok(),
            );
            (1, progress.and(answer))
        }
    };
    output_status(module, status, written)
}

fn output_status(module: &Module<'_>, status: i32, written: io::Result<()>) -> i32 {
    if let Err(error) = written {
        let outcome = if status == 0 { "completed" } else { "refused" };
        errln!(
            "{} {RESTORE}: {outcome}, but couldn't write the JSON output: {error}",
            module.binary
        );
        return 1;
    }
    status
}

fn refused(
    module: &Module<'_>,
    refusal: &Refusal,
    seen: &Seen,
    in_run: bool,
    as_json: bool,
) -> io::Result<()> {
    errln!(
        "{} {RESTORE}: refused: {}: {refusal}",
        module.binary,
        refusal.code()
    );
    if as_json {
        return print_json(
            json!({"result": "refused", "code": answer_code(refusal, in_run),
            "sentence": refusal.sentence()}),
            seen,
        );
    }
    Ok(())
}

/// The code of a refusal in `restore`'s JSON answer: underscores, never hyphens, and
/// the shared names of the contract where one fits. `restore-install` never uses this.
fn answer_code(refusal: &Refusal, in_run: bool) -> String {
    match refusal {
        // The person said yes to a plan that doesn't name the unreadable store.
        Refusal::HereUnreadable(_) if in_run => "plan_changed".into(),
        // By hand, `--replace` is the yes.
        Refusal::HereUnreadable(_) => "would_delete".into(),
        Refusal::NamespaceAhead { .. } | Refusal::FormatAhead { .. } => "update_required".into(),
        Refusal::ForeignStore(_) => "other_module".into(),
        Refusal::BackupDescriptionUnreadable(_) => "folder_unreadable".into(),
        Refusal::ModuleRunning(_) => "in_use".into(),
        other => other.code().replace('-', "_"),
    }
}

fn answered(
    module: &Module<'_>,
    placed: Option<&Placed>,
    undone: bool,
    seen: &Seen,
    computer: Option<String>,
    as_json: bool,
) -> io::Result<()> {
    let mut sentence = sentence(placed.is_some(), undone, seen, computer.as_deref());
    if let Some(placed) = placed {
        for stayed in &placed.stayed {
            sentence.push_str(&format!(" {} stayed: {}.", stayed.name, stayed.reason));
        }
    }
    if as_json {
        // The codes stand for the sentence, so that an app can say it in its own words.
        let answer = match (placed, undone) {
            (Some(placed), false) => json!({"result": "placed",
                "code": "placed",
                "sentence": sentence, "undo": placed.undo.display().to_string()}),
            (Some(placed), true) => json!({"result": "undone",
                "code": "undone",
                "sentence": sentence, "undo": placed.undo.display().to_string()}),
            (None, _) => json!({"result": "would_place", "code": "would_place",
                "sentence": sentence}),
        };
        return print_json(answer, seen);
    }
    outln!("{sentence}");
    if let Some(placed) = placed {
        outln!(
            "{} {RESTORE}: the files from before are in {folder}; to go back, stop the module and run: {} {RESTORE} --undo {folder}",
            module.binary,
            module.binary,
            folder = placed.undo.display(),
        );
        if let Some(detail) = &placed.live_unreadable {
            outln!(
                "{} {RESTORE}: the store from before could not be read ({detail})",
                module.binary
            );
        }
    }
    Ok(())
}

fn answered_nothing(seen: &Seen, as_json: bool, here: bool) -> io::Result<()> {
    let sentence = if here && seen.unreadable {
        "The chats on this computer can't be read. A restore would put them aside."
    } else if here {
        "A restore would not delete any chats here."
    } else {
        "There is nothing from a restore to put back."
    };
    if as_json {
        return print_json(
            json!({"result": "nothing", "code": "nothing", "sentence": sentence}),
            seen,
        );
    } else {
        outln!("{sentence}");
    }
    Ok(())
}

/// Always the last line, on one line.
fn print_json(answer: serde_json::Value, seen: &Seen) -> io::Result<()> {
    write_all(format!("{}\n", with_what_was_seen(answer, seen)).as_bytes())
}

fn with_what_was_seen(mut answer: serde_json::Value, seen: &Seen) -> serde_json::Value {
    // A count that couldn't be read leaves its row out of the list.
    let counted = |count: Option<u64>| match count {
        Some(count) => json!([{"what": "chats", "count": count}]),
        None => json!([]),
    };
    answer["comes_back"] = counted(seen.comes_back);
    answer["here_now"] = if seen.unreadable {
        json!([{"what": "unreadable"}])
    } else {
        counted(seen.here_now.filter(|count| *count > 0))
    };
    if let Some(bytes) = seen.needs_bytes {
        answer["needs_bytes"] = json!(bytes);
    }
    answer
}

fn chats(count: u64) -> String {
    match count {
        1 => "1 chat".into(),
        count => format!("{count} chats"),
    }
}

fn sentence(placed: bool, undone: bool, seen: &Seen, computer: Option<&str>) -> String {
    let back = seen
        .comes_back
        .map_or_else(|| "The chats".to_owned(), chats);
    let here = seen.here_now.filter(|count| *count > 0).map(chats);
    let are = if seen.comes_back == Some(1) {
        "is"
    } else {
        "are"
    };
    if undone {
        return format!("{back} from before the restore {are} in place again.");
    }
    let from = computer.map_or_else(
        || "the backup".to_owned(),
        |name| format!("the backup of the computer “{name}”"),
    );
    let mut text = match placed {
        true => format!("{back} from {from} {are} in place."),
        false => format!("{back} from {from} can be brought back."),
    };
    if let Some(here) = here {
        text.push_str(&match placed {
            true => format!(" What was on this computer before ({here}) was set aside."),
            false => format!(" What is on this computer now ({here}) would be set aside."),
        });
    }
    text.push_str(match placed {
        true => " Messages that still waited when the backup was made won't be sent by themselves.",
        false => {
            " Messages that still waited when the backup was made wouldn't be sent by themselves."
        }
    });
    text
}

/// Find this module's entries in the backup's folder.
fn locate(module: &Module<'_>, entries: &Entries<'_>, folder: &Path) -> Result<Located, Refusal> {
    if !folder.is_dir() {
        return Err(Refusal::BackupWithoutStore(format!(
            "{} is not a folder",
            folder.display()
        )));
    }
    let description = describe(module, folder)?;
    if let Some(description) = &description {
        check_formats(description, entries)?;
    }
    let undo_dir = match description.as_ref().and_then(|d| d.undo.as_deref()) {
        Some(raw) => {
            let path = PathBuf::from(raw);
            super::validate_caller_undo(&path)?;
            Some(path)
        }
        None => None,
    };
    let entry_path = |id: &str| -> Result<Option<PathBuf>, Refusal> {
        let path = match &description {
            Some(description) => {
                let Some(entry) = description.entries.iter().find(|entry| entry.id == id) else {
                    return Ok(None);
                };
                let path = Path::new(&entry.path);
                let inside =
                    |part: Component<'_>| matches!(part, Component::Normal(_) | Component::CurDir);
                if !path.components().all(inside) {
                    return Err(Refusal::BackupDescriptionUnreadable(format!(
                        "{DESCRIPTION_FILE} names {:?}, which is outside the backup's folder",
                        entry.path
                    )));
                }
                folder.join(path)
            }
            None => folder.join(id.replace('/', "_")),
        };
        Ok(Some(path))
    };
    let entry = |id: &str| Ok::<_, Refusal>(entry_path(id)?.filter(|path| path.exists()));
    let missing =
        |what: &str| Refusal::BackupWithoutStore(format!("{} has no {what}", folder.display()));
    let is_file = |id: &str| {
        description.as_ref().is_some_and(|description| {
            let mut entries = description.entries.iter();
            entries.any(|entry| entry.id == id && entry.to_is.as_deref() == Some("file"))
        })
    };
    let one_database = |id: &str, name: &'static str| -> Result<Option<PathBuf>, Refusal> {
        let Some(path) = entry(id)? else {
            return Ok(None);
        };
        if is_file(id) && path.is_dir() {
            return only_file(&path).map(Some);
        }
        Ok(Some(database(&path, name)?.ok_or_else(|| missing(name))?))
    };
    let store = one_database(entries.store, STORE_FILE)?.ok_or_else(|| missing(entries.store))?;
    let payer = one_database(entries.payer, super::PAYER_FILE)?;
    let (closed_history, missing_closed_history) = match entry_path(entries.closed_history)? {
        Some(path) => match path.metadata() {
            Ok(metadata) if metadata.is_dir() => (Some(path), None),
            Ok(_) => (None, description.as_ref().map(|_| path)),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                (None, description.as_ref().map(|_| path))
            }
            Err(error) => {
                return Err(Refusal::BackupDescriptionUnreadable(format!(
                    "{}: {error}",
                    path.display()
                )))
            }
        },
        None => (None, None),
    };
    Ok(Located {
        store,
        backup: Backup {
            removals: entry(entries.removals)?.filter(|path| path.join("journal").is_file()),
            closed_history,
            payer,
            undo_dir,
            ..Backup::default()
        },
        computer: description
            .and_then(|description| description.computer?.name)
            .filter(|name| !name.trim().is_empty()),
        missing_closed_history,
    })
}

fn describe(module: &Module<'_>, folder: &Path) -> Result<Option<Description>, Refusal> {
    let path = folder.join(DESCRIPTION_FILE);
    let unreadable =
        |why: String| Refusal::BackupDescriptionUnreadable(format!("{}: {why}", path.display()));
    let bytes = match fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(unreadable(error.to_string())),
    };
    if bytes.len() > MAX_DESCRIPTION_BYTES {
        return Err(unreadable(format!("is over 1 MiB ({} bytes)", bytes.len())));
    }
    let description: Description =
        serde_json::from_slice(&bytes).map_err(|error| unreadable(error.to_string()))?;
    if description.format != DESCRIPTION_FORMAT {
        return Err(unreadable(format!(
            "its format is {:?}, not {DESCRIPTION_FORMAT:?}",
            description.format
        )));
    }
    if let Some(named) = &description.module {
        if named != module.module_id {
            return Err(unreadable(format!(
                "it describes the backup of {named}, not of {}",
                module.module_id
            )));
        }
    }
    if description.entries.len() > MAX_ENTRIES {
        return Err(unreadable(format!(
            "it names {} entries, more than {MAX_ENTRIES}",
            description.entries.len()
        )));
    }

    let mut ids = HashSet::new();
    for entry in &description.entries {
        if !ids.insert(&entry.id) {
            return Err(unreadable(format!("it names entry {:?} twice", entry.id)));
        }
        if !valid_entry_path(&entry.path) {
            return Err(unreadable(format!(
                "it names {:?}, which isn't a plain relative path inside the folder",
                entry.path
            )));
        }
    }
    // Equal paths, or one entry's path inside another's, name the same place twice.
    // With the paths sorted, only neighbours in the order can overlap.
    let mut paths: Vec<Vec<&str>> = description
        .entries
        .iter()
        .map(|entry| entry.path.split('/').collect())
        .collect();
    paths.sort();
    for pair in paths.windows(2) {
        if pair[1].starts_with(&pair[0]) {
            return Err(unreadable(
                "one entry's path is the same as or lies inside another's".into(),
            ));
        }
    }
    check_entry_links_and_digests(folder, &description.entries).map_err(unreadable)?;
    Ok(Some(description))
}

/// Whether `raw` is a relative path whose every part is a plain name: no empty part,
/// `.` or `..`, backslash, drive letter or stream name.
fn valid_entry_path(raw: &str) -> bool {
    if raw.is_empty() || raw.starts_with('/') || raw.contains('\\') || raw.contains('\0') {
        return false;
    }
    let parts_ok = raw
        .split('/')
        .all(|part| !part.is_empty() && part != "." && part != ".." && !part.contains(':'));
    parts_ok
        && Path::new(raw)
            .components()
            .all(|part| matches!(part, Component::Normal(_)))
}

fn check_entry_links_and_digests(folder: &Path, entries: &[Entry]) -> Result<(), String> {
    let canon_root = folder
        .canonicalize()
        .map_err(|error| format!("cannot resolve {}: {error}", folder.display()))?;
    for entry in entries {
        let parts: Vec<&str> = entry.path.split('/').collect();
        let mut current = folder.to_path_buf();
        for (index, part) in parts.iter().enumerate() {
            current.push(part);
            match fs::symlink_metadata(&current) {
                Ok(meta) if meta.file_type().is_symlink() => {
                    if index + 1 == parts.len() {
                        return Err(format!("entry {:?} is itself a link", entry.path));
                    }
                    match current.canonicalize() {
                        // A link that stays inside the backup's folder leads nowhere new.
                        Ok(target) if target.starts_with(&canon_root) => {}
                        _ => {
                            return Err(format!(
                                "entry {:?} leaves the folder through a link",
                                entry.path
                            ));
                        }
                    }
                }
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => break,
                Err(error) => return Err(format!("{}: {error}", current.display())),
            }
        }
        if let Some(expected) = &entry.digest {
            let full = folder.join(&entry.path);
            let actual = entry_digest(&full).map_err(|error| {
                format!("cannot read entry {:?} for its digest: {error}", entry.path)
            })?;
            let want = expected.strip_prefix("sha256:").unwrap_or(expected);
            if !actual.eq_ignore_ascii_case(want) {
                return Err(format!("entry {:?} differs from its digest", entry.path));
            }
        }
    }
    Ok(())
}

/// The declared format numbers an entry carries that this program can't read make a
/// newer-version refusal. Without the member, nothing is decided here.
fn check_formats(description: &Description, entries: &Entries<'_>) -> Result<(), Refusal> {
    for entry in &description.entries {
        let Some(formats) = &entry.formats else {
            continue;
        };
        for (name, &number) in formats {
            if let Some(readable) = (entries.formats)(name) {
                if number > readable {
                    return Err(Refusal::FormatAhead {
                        name: name.clone(),
                        recorded: number,
                        readable,
                    });
                }
            }
        }
    }
    Ok(())
}

/// SHA-256 of the lines `<sha256 of file>  <path in entry>\n` for every regular file
/// of the entry, sorted by path bytes.
fn entry_digest(path: &Path) -> io::Result<String> {
    let mut files: Vec<(String, PathBuf)> = Vec::new();
    collect_digest_files(path, path, &mut files)?;
    files.sort_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));
    let mut hasher = Sha256::new();
    for (relative, full) in &files {
        let file_hex = file_sha256(full)?;
        hasher.update(format!("{file_hex}  {relative}\n").as_bytes());
    }
    Ok(hex_of(&hasher.finalize()))
}

fn collect_digest_files(
    root: &Path,
    current: &Path,
    out: &mut Vec<(String, PathBuf)>,
) -> io::Result<()> {
    let meta = fs::symlink_metadata(current)?;
    if meta.is_file() {
        let relative = if current == root {
            current
                .file_name()
                .map(|name| name.to_string_lossy().into_owned())
                .unwrap_or_default()
        } else {
            current
                .strip_prefix(root)
                .unwrap_or(current)
                .components()
                .map(|part| part.as_os_str().to_string_lossy().into_owned())
                .collect::<Vec<_>>()
                .join("/")
        };
        out.push((relative, current.to_path_buf()));
        return Ok(());
    }
    if meta.is_dir() {
        for entry in fs::read_dir(current)? {
            let entry = entry?;
            let kind = entry.file_type()?;
            if kind.is_dir() || kind.is_file() {
                collect_digest_files(root, &entry.path(), out)?;
            }
        }
    }
    Ok(())
}

fn file_sha256(path: &Path) -> io::Result<String> {
    let mut file = fs::File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buffer = [0u8; 64 * 1024];
    loop {
        let read = file.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    Ok(hex_of(&hasher.finalize()))
}

fn hex_of(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// The only file of an entry whose `restore.json` says `to_is: "file"`, whatever its name.
fn only_file(entry: &Path) -> Result<PathBuf, Refusal> {
    let mut files = fs::read_dir(entry)?;
    match (files.next().transpose()?, files.next()) {
        (Some(file), None) if file.file_type()?.is_file() => Ok(file.path()),
        _ => Err(Refusal::BackupDescriptionUnreadable(format!(
            "{} doesn't hold exactly one file",
            entry.display()
        ))),
    }
}

/// The database file `name` of an entry: the entry itself, or the one below its folder.
fn database(entry: &Path, name: &str) -> Result<Option<PathBuf>, Refusal> {
    if entry.is_file() {
        return Ok(Some(entry.into()));
    }
    let mut found: Option<PathBuf> = None;
    let mut folders = vec![(entry.to_path_buf(), 0)];
    while let Some((folder, depth)) = folders.pop() {
        for inside in fs::read_dir(&folder)? {
            let inside = inside?;
            let (path, kind) = (inside.path(), inside.file_type()?);
            if kind.is_dir() && depth < DEEPEST {
                folders.push((path, depth + 1));
            } else if kind.is_file() && inside.file_name() == name {
                if let Some(other) = found.replace(path) {
                    return Err(Refusal::BackupWithoutStore(format!(
                        "{} holds more than one {name}: {} is one",
                        entry.display(),
                        other.display()
                    )));
                }
            }
        }
    }
    Ok(found)
}

impl Refusal {
    /// What a person is told, in one plain sentence.
    pub fn sentence(&self) -> String {
        let text = match self {
            Self::Usage(_) => "The restore was called in a wrong way.",
            Self::ScratchMissing(_) | Self::BackupWithoutStore(_) => {
                "The backup's folder doesn't hold any chats."
            }
            Self::ScratchIsLive(_) => {
                "These are the chats that are in use now, not a backup of them."
            }
            Self::ScratchHasJournal(_) => {
                "The backup's files aren't complete, because something changed them after they were restored."
            }
            Self::NotSqlite(_) | Self::ScratchUnreadable(_) | Self::IntegrityFailed(_) => {
                "The backup's files are damaged."
            }
            Self::ForeignStore(_) => "The backup belongs to another part of CortexKit.",
            Self::StoreBeforeSquashPoint(_) => {
                "The backup was made by a version that is too old for this one."
            }
            Self::NamespaceAhead { .. } | Self::FormatAhead { .. } => {
                "The backup was made by a newer version, so update CortexKit first."
            }
            Self::RunUnknown(_) => "The CortexKit service didn't confirm this restore run.",
            Self::CopyAheadOfRemovals { .. } => {
                "The list of deleted chats is older than the backup's chats, so a deleted one could come back."
            }
            Self::RemovalsJournalMissing { .. } => {
                "The backup's list of deleted chats is missing, so a deleted one could come back."
            }
            Self::RemovalsJournalUnreadable(_)
            | Self::RemovalsOwnerMismatch(_)
            | Self::RemovalsHandlerRequired => {
                "The list of deleted chats can't be used, so a deleted one could come back."
            }
            Self::ModuleRunning(_) => {
                "The chats are in use now, because their part of CortexKit is still running."
            }
            Self::HostsMayBeAlive(_) => {
                "A program that a chat runs in may still be open, so its files can't be exchanged."
            }
            Self::HereUnreadable(_) => "The chats on this computer can't be read.",
            Self::PayerUnreadable(_) => "The billing records on this computer can't be read.",
            Self::BackupDescriptionUnreadable(_) => {
                "The description of the backup can't be read."
            }
            Self::UndoFolderUnknown(_) => "There is nothing in this folder to go back to.",
            Self::UndoFolderUsed(_) => "What this folder held is in use again already.",
            Self::UndoFolderOutOfOrder(_) => "A later restore has to be undone first.",
            Self::UndoFolderIncomplete { .. } => {
                "Some of the files to go back to are missing."
            }
            Self::StoreIdMismatch { .. } => {
                "The backup is one of other chats than those on this computer."
            }
            Self::InterruptedInstall(_) => {
                "An earlier restore was cut off in the middle, which only a real run of the restore can settle."
            }
            Self::VerifyFailed(_) => "This version can't open the backup's chats.",
            Self::PlaceFailed {
                rolled_back: true, ..
            } => "The backup couldn't be put in place, and everything is as it was before.",
            Self::PlaceFailed {
                rolled_back: false, ..
            } => {
                "The backup couldn't be put in place completely, and running the restore again settles that."
            }
            Self::Io(_) => "The files couldn't be read or written.",
        };
        text.into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(list: &[&str]) -> Vec<OsString> {
        list.iter().map(OsString::from).collect()
    }

    #[test]
    fn the_flags_are_read_and_wrong_calls_are_refused() {
        let live = Path::new("/live");
        let parsed = parse(args(&["/b", "--replace", "--json", "--check"]), live).unwrap();
        assert_eq!(
            parsed.asked,
            Asked::TakeOver {
                folder: "/b".into(),
                replace: true,
                check: true
            }
        );
        assert_eq!(parsed.into, live);
        let parsed = parse(args(&["--undo", "/u", "--into", "/other"]), live).unwrap();
        assert_eq!(parsed.asked, Asked::Undo("/u".into()));
        assert_eq!(parsed.into, Path::new("/other"));
        for wrong in [
            &[][..],
            &["--json"],
            &["/b", "/c"],
            &["/b", "--undo", "/u"],
            &["--undo", "/u", "--check"],
            &["--undo", "/u", "--replace"],
            &["--undo"],
            &["/b", "--json", "--json"],
            &["/b", "--from-backup"],
            &["/b", "--run"],
            &["/b", "--run", "a", "--run", "b"],
        ] {
            let refusal = parse(args(wrong), live).unwrap_err();
            assert_eq!(refusal.code(), "usage", "{wrong:?}");
        }
        let with_run = parse(args(&["/b", "--run", "rr_1", "--json"]), live).unwrap();
        assert_eq!(with_run.run.as_deref(), Some("rr_1"));
    }

    const ENTRIES: Entries<'static> = Entries {
        store: "demo/store",
        removals: "demo/removals",
        closed_history: "demo/closed-history",
        payer: "demo/payer",
        formats: |name| match name {
            "store.db" => Some(34),
            "payer/payer.db" => Some(3),
            "sessions" => Some(26),
            _ => None,
        },
    };

    fn module() -> Module<'static> {
        Module {
            binary: "ck-demo",
            module_id: "demo",
            high_water_module_id: "demo",
            default_namespace: "default",
            default_dir: "/live".into(),
            identifying_namespaces: &[],
            chains: vec![],
            check_versions: None,
            migrate: &|_| Ok(()),
            check_placement: None,
            ask_run: None,
            confirm: None,
            undo_files: None,
            removals: None,
            chats: None,
            carry: None,
            payer: None,
            closed_history_local: &[],
        }
    }

    fn touch(path: &Path) {
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, b"").unwrap();
    }

    #[test]
    fn the_entries_are_found_by_their_folders_names() {
        let root = tempfile::tempdir().unwrap();
        let locate = || locate(&module(), &ENTRIES, root.path());
        assert_eq!(locate().unwrap_err().code(), "backup-without-store");
        touch(&root.path().join("demo_store/some/place/store.db"));
        let found = locate().unwrap();
        assert_eq!(
            found.store,
            root.path().join("demo_store/some/place/store.db")
        );
        assert_eq!(found.backup, Backup::default());
        touch(&root.path().join("demo_payer/payer.db"));
        touch(&root.path().join("demo_removals/journal"));
        touch(&root.path().join("demo_closed-history/heads/head"));
        let found = locate().unwrap();
        assert_eq!(
            found.backup,
            Backup {
                payer: Some(root.path().join("demo_payer/payer.db")),
                removals: Some(root.path().join("demo_removals")),
                closed_history: Some(root.path().join("demo_closed-history")),
                ..Backup::default()
            }
        );
        touch(&root.path().join("demo_store/another/store.db"));
        assert_eq!(locate().unwrap_err().code(), "backup-without-store");
    }

    #[test]
    fn restore_reports_a_named_closed_history_folder_that_is_missing() {
        let root = tempfile::tempdir().unwrap();
        touch(&root.path().join("0/store.db"));
        let closed = root.path().join("1");
        fs::write(root.path().join(DESCRIPTION_FILE), json!({
            "format": DESCRIPTION_FORMAT,
            "entries": [{"id": ENTRIES.store, "path": "0"}, {"id": ENTRIES.closed_history, "path": "1"}]
        }).to_string()).unwrap();
        let locate = || locate(&module(), &ENTRIES, root.path()).unwrap();
        let missing = locate();
        assert_eq!(missing.missing_closed_history.as_ref(), Some(&closed));
        assert_eq!(missing.backup.closed_history, None);
        fs::create_dir(&closed).unwrap();
        let found = locate();
        assert_eq!(found.missing_closed_history, None);
        assert_eq!(found.backup.closed_history, Some(closed));
    }

    /// Members that this command doesn't know are the backup service's own.
    #[test]
    fn the_description_says_where_the_entries_are_and_which_computer_they_are_from() {
        let root = tempfile::tempdir().unwrap();
        touch(&root.path().join("0/data/store.db"));
        touch(&root.path().join("1/journal"));
        // By its name this would be another store's.
        touch(&root.path().join("demo_payer/payer.db"));
        let describe = |description: serde_json::Value| {
            fs::write(
                root.path().join(DESCRIPTION_FILE),
                serde_json::to_vec(&description).unwrap(),
            )
            .unwrap();
            locate(&module(), &ENTRIES, root.path())
        };
        let whole = json!({"format": "engram-restore/v1", "module": "demo", "run": "r1",
            "computer": {"name": "Studio", "machine_id": "m"}, "made_at_ms": 1,
            "this_computer": false, "later": [], "entries": [
                {"id": "demo/store", "path": "0/data/store.db", "bytes": 0},
                {"id": "demo/removals", "path": "1"}]});
        let found = describe(whole.clone()).unwrap();
        assert_eq!(found.store, root.path().join("0/data/store.db"));
        assert_eq!(found.backup.removals, Some(root.path().join("1")));
        assert_eq!(found.backup.payer, None);
        assert_eq!(found.computer.as_deref(), Some("Studio"));

        for (member, value) in [
            ("format", json!("engram-restore/v2")),
            ("module", json!("another")),
            (
                "entries",
                json!([{"id": "demo/store", "path": "../elsewhere/store.db"}]),
            ),
        ] {
            let mut wrong = whole.clone();
            wrong[member] = value;
            assert_eq!(
                describe(wrong).unwrap_err().code(),
                "backup-description-unreadable",
                "{member}"
            );
        }
    }

    /// The service asks the person about what stands here, so an unreadable store may not look
    /// like a computer without chats.
    #[test]
    fn an_answer_names_a_store_that_cannot_be_read() {
        let here = |seen: &Seen| with_what_was_seen(json!({}), seen)["here_now"].clone();
        let unreadable = Seen {
            unreadable: true,
            ..Seen::default()
        };
        assert_eq!(here(&unreadable), json!([{"what": "unreadable"}]));
        let one = Seen {
            here_now: Some(1),
            ..Seen::default()
        };
        assert_eq!(here(&one), json!([{"what": "chats", "count": 1}]));
        assert_eq!(here(&Seen::default()), json!([]));
    }

    #[test]
    fn a_person_is_told_what_happens_to_the_chats() {
        let seen = Seen {
            comes_back: Some(312),
            here_now: Some(1),
            needs_bytes: None,
            ..Seen::default()
        };
        assert_eq!(
            sentence(true, false, &seen, Some("Studio")),
            "312 chats from the backup of the computer “Studio” are in place. What was on this computer before (1 chat) was set aside. Messages that still waited when the backup was made won't be sent by themselves."
        );
        assert_eq!(
            sentence(false, false, &Seen { here_now: Some(0), ..seen.clone() }, None),
            "312 chats from the backup can be brought back. Messages that still waited when the backup was made wouldn't be sent by themselves."
        );
        assert_eq!(
            sentence(true, true, &seen, None),
            "312 chats from before the restore are in place again."
        );
        let one = Seen {
            comes_back: Some(1),
            ..Seen::default()
        };
        assert_eq!(
            sentence(true, true, &one, None),
            "1 chat from before the restore is in place again."
        );
        assert!(
            sentence(true, false, &one, None).starts_with("1 chat from the backup is in place.")
        );
    }

    fn write_description(root: &Path, value: &serde_json::Value) {
        fs::write(
            root.join(DESCRIPTION_FILE),
            serde_json::to_vec(value).unwrap(),
        )
        .unwrap();
    }

    fn base_description() -> serde_json::Value {
        json!({"format": "engram-restore/v1", "module": "demo", "entries": [
            {"id": "demo/store", "path": "0/data/store.db"},
            {"id": "demo/removals", "path": "1"}]})
    }

    fn refusal_code(root: &Path) -> String {
        let refusal = locate(&module(), &ENTRIES, root).unwrap_err();
        assert_eq!(
            refusal.code(),
            "backup-description-unreadable",
            "{refusal:?}"
        );
        answer_code(&refusal, false)
    }

    fn is_valid_code(code: &str) -> bool {
        let mut chars = code.chars();
        let Some(first) = chars.next() else {
            return false;
        };
        code.len() <= 64
            && first.is_ascii_lowercase()
            && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
    }

    #[test]
    fn two_entries_with_the_same_id_are_refused_even_for_an_unknown_entry() {
        let root = tempfile::tempdir().unwrap();
        touch(&root.path().join("0/data/store.db"));
        touch(&root.path().join("1/journal"));

        let mut twice_known = base_description();
        twice_known["entries"]
            .as_array_mut()
            .unwrap()
            .push(json!({"id": "demo/store", "path": "2/store.db"}));
        write_description(root.path(), &twice_known);
        assert_eq!(refusal_code(root.path()), "folder_unreadable");

        // An entry that isn't ours still may not name an id twice.
        let mut twice_unknown = base_description();
        twice_unknown["entries"].as_array_mut().unwrap().extend([
            json!({"id": "another-module/thing", "path": "other-a"}),
            json!({"id": "another-module/thing", "path": "other-b"}),
        ]);
        write_description(root.path(), &twice_unknown);
        assert_eq!(refusal_code(root.path()), "folder_unreadable");

        // One unknown entry, with unknown members beside it, is passed over.
        let mut one_unknown = base_description();
        one_unknown["entries"].as_array_mut().unwrap().push(
            json!({"id": "another-module/thing", "path": "other-a", "to": "x", "format": 2, "extra": [1, 2]}),
        );
        write_description(root.path(), &one_unknown);
        assert!(locate(&module(), &ENTRIES, root.path()).is_ok());
    }

    #[test]
    fn the_reader_refuses_every_rule_of_the_folder_and_passes_over_the_rest() {
        let root = tempfile::tempdir().unwrap();
        touch(&root.path().join("0/data/store.db"));
        touch(&root.path().join("1/journal"));
        let whole = base_description();

        // A document without `entries`.
        let mut no_entries = whole.clone();
        no_entries.as_object_mut().unwrap().remove("entries");
        write_description(root.path(), &no_entries);
        assert_eq!(refusal_code(root.path()), "folder_unreadable");

        // Paths: twice, inside another, absolute, empty, `.`, `..`, backslash, drive, stream.
        for bad in [
            json!([{"id": "demo/store", "path": "0"}, {"id": "demo/removals", "path": "0"}]),
            json!([{"id": "demo/store", "path": "0"}, {"id": "demo/removals", "path": "0/sub"}]),
            json!([{"id": "demo/store", "path": "0/sub/deep"}, {"id": "demo/removals", "path": "0/sub"}]),
            json!([{"id": "demo/store", "path": "/abs/store.db"}]),
            json!([{"id": "demo/store", "path": ""}]),
            json!([{"id": "demo/store", "path": "."}]),
            json!([{"id": "demo/store", "path": "a/./b"}]),
            json!([{"id": "demo/store", "path": "a/../b"}]),
            json!([{"id": "demo/store", "path": "a//b"}]),
            json!([{"id": "demo/store", "path": "a\\b"}]),
            json!([{"id": "demo/store", "path": "C:/store.db"}]),
            json!([{"id": "demo/store", "path": "C:store.db"}]),
            json!([{"id": "demo/store", "path": "store.db:stream"}]),
        ] {
            let mut doc = whole.clone();
            doc["entries"] = bad;
            write_description(root.path(), &doc);
            assert_eq!(refusal_code(root.path()), "folder_unreadable", "{doc}");
        }

        // Size over 1 MiB, and more than 4096 entries.
        let mut big = whole.clone();
        big["pad"] = json!("x".repeat(MAX_DESCRIPTION_BYTES));
        write_description(root.path(), &big);
        assert_eq!(refusal_code(root.path()), "folder_unreadable");

        let many = |count: usize| {
            let mut entries = vec![json!({"id": "demo/store", "path": "0"})];
            for index in 1..count {
                entries
                    .push(json!({"id": format!("other/{index}"), "path": format!("extra{index}")}));
            }
            let mut doc = whole.clone();
            doc["entries"] = json!(entries);
            doc
        };
        write_description(root.path(), &many(MAX_ENTRIES + 1));
        assert_eq!(refusal_code(root.path()), "folder_unreadable");
        write_description(root.path(), &many(MAX_ENTRIES));
        assert!(locate(&module(), &ENTRIES, root.path()).is_ok());

        // Digest: exact match accepted, differing digest refused, missing digest fine.
        let notes = root.path().join("2/notes");
        fs::create_dir_all(notes.join("sub")).unwrap();
        fs::write(notes.join("a.txt"), b"chat log line\n").unwrap();
        let mut with_digest = whole.clone();
        with_digest["entries"].as_array_mut().unwrap().push(json!({
            "id": "demo/notes", "path": "2/notes",
            "digest": "sha256:09bb6ff3a2ae32e51f3745bd0403a3e738c2785b645f67454382138da1ac2189"
        }));
        write_description(root.path(), &with_digest);
        assert!(
            locate(&module(), &ENTRIES, root.path()).is_err(),
            "missing sub/b.txt"
        );
        fs::write(notes.join("sub/b.txt"), b"second\n").unwrap();
        assert!(locate(&module(), &ENTRIES, root.path()).is_ok());
        with_digest["entries"][2]["digest"] =
            json!("sha256:0000000000000000000000000000000000000000000000000000000000000000");
        write_description(root.path(), &with_digest);
        assert_eq!(refusal_code(root.path()), "folder_unreadable");

        // Single known vector for one file as an entry.
        let single = root.path().join("3");
        fs::create_dir(&single).unwrap();
        fs::write(single.join("notes.txt"), b"chat log line\n").unwrap();
        let mut one_file = whole.clone();
        one_file["entries"].as_array_mut().unwrap().push(json!({
            "id": "demo/notes", "path": "3/notes.txt",
            "digest": "sha256:da01c129ba90646a6033189c7ed72562453627b977d8fe2d2049e36f604cfade"
        }));
        write_description(root.path(), &one_file);
        assert!(locate(&module(), &ENTRIES, root.path()).is_ok());
    }

    #[cfg(unix)]
    #[test]
    fn a_link_entry_or_a_path_leaving_through_a_link_is_refused() {
        let root = tempfile::tempdir().unwrap();
        touch(&root.path().join("0/data/store.db"));
        let outside = tempfile::tempdir().unwrap();
        fs::write(outside.path().join("store.db"), b"outside").unwrap();
        // A link that stays inside the folder is fine.
        std::os::unix::fs::symlink(root.path().join("0"), root.path().join("inside-link")).unwrap();
        let mut doc = base_description();
        write_description(root.path(), &doc);
        assert!(locate(&module(), &ENTRIES, root.path()).is_ok());

        // The entry itself is a link.
        std::os::unix::fs::symlink(root.path().join("0"), root.path().join("link-entry")).unwrap();
        doc["entries"][0]["path"] = json!("link-entry");
        write_description(root.path(), &doc);
        assert_eq!(refusal_code(root.path()), "folder_unreadable");

        // An intermediate link that leads out of the folder.
        std::os::unix::fs::symlink(outside.path(), root.path().join("out-link")).unwrap();
        doc["entries"][0]["path"] = json!("out-link");
        write_description(root.path(), &doc);
        assert_eq!(refusal_code(root.path()), "folder_unreadable");
    }

    #[test]
    fn caller_undo_and_formats_and_codes_follow_the_answer_contract() {
        let root = tempfile::tempdir().unwrap();
        touch(&root.path().join("0/data/store.db"));
        let undo = tempfile::tempdir().unwrap();

        let mut doc = base_description();
        doc["restore_run"] = json!("rr_123");
        doc["undo"] = json!(undo.path().to_string_lossy());
        doc["entries"][0]["to"] = json!("store.db");
        doc["entries"][0]["format"] = json!("sqlite");
        doc["entries"][0]["formats"] = json!({"store.db": 34, "sessions": 26});
        write_description(root.path(), &doc);
        let found = locate(&module(), &ENTRIES, root.path()).unwrap();
        assert_eq!(found.backup.undo_dir.as_deref(), Some(undo.path()));

        // Higher than this program reads -> `update_required`.
        for (name, number) in [("store.db", 35), ("payer/payer.db", 4), ("sessions", 27)] {
            let mut ahead = doc.clone();
            ahead["entries"][0]["formats"] = json!({name: number});
            write_description(root.path(), &ahead);
            let refusal = locate(&module(), &ENTRIES, root.path()).unwrap_err();
            assert_eq!(answer_code(&refusal, false), "update_required", "{name}");
            assert_eq!(
                refusal.sentence(),
                "The backup was made by a newer version, so update CortexKit first."
            );
        }

        // Bad `undo` values.
        let file_path = root.path().join("plain-file");
        fs::write(&file_path, b"x").unwrap();
        for bad_undo in [
            json!("relative/undo"),
            json!(file_path.to_string_lossy()),
            json!(root.path().join("absent-undo").to_string_lossy()),
        ] {
            let mut bad = doc.clone();
            bad["undo"] = bad_undo;
            write_description(root.path(), &bad);
            assert_eq!(refusal_code(root.path()), "folder_unreadable");
        }
        #[cfg(unix)]
        {
            let link = root.path().join("undo-link");
            std::os::unix::fs::symlink(undo.path(), &link).unwrap();
            let mut bad = doc.clone();
            bad["undo"] = json!(link.to_string_lossy());
            write_description(root.path(), &bad);
            assert_eq!(refusal_code(root.path()), "folder_unreadable");
        }

        // Shared names and underscore spellings for every refusal kind.
        for (refusal, expected) in [
            (
                Refusal::NamespaceAhead {
                    namespace: "x".into(),
                    recorded: 2,
                    chain: 1,
                },
                "update_required",
            ),
            (Refusal::ForeignStore("x".into()), "other_module"),
            (Refusal::ModuleRunning("x".into()), "in_use"),
            (Refusal::HostsMayBeAlive("x".into()), "hosts_may_be_alive"),
            (Refusal::HereUnreadable("x".into()), "would_delete"),
            (Refusal::RunUnknown("x".into()), "run_unknown"),
        ] {
            assert_eq!(answer_code(&refusal, false), expected);
        }
        let unreadable = Refusal::HereUnreadable("x".into());
        assert_eq!(answer_code(&unreadable, true), "plan_changed");
        for refusal in [
            Refusal::Usage("x".into()),
            Refusal::ScratchMissing("/x".into()),
            Refusal::ScratchIsLive("/x".into()),
            Refusal::ScratchHasJournal("/x".into()),
            Refusal::NotSqlite("/x".into()),
            Refusal::ScratchUnreadable("x".into()),
            Refusal::IntegrityFailed("x".into()),
            Refusal::ForeignStore("x".into()),
            Refusal::StoreBeforeSquashPoint("x".into()),
            Refusal::NamespaceAhead {
                namespace: "x".into(),
                recorded: 2,
                chain: 1,
            },
            Refusal::CopyAheadOfRemovals {
                journal_seq: 1,
                copy_seq: 2,
            },
            Refusal::RemovalsJournalMissing {
                copy_seq: 1,
                dir: "/x".into(),
            },
            Refusal::RemovalsJournalUnreadable("x".into()),
            Refusal::RemovalsOwnerMismatch("x".into()),
            Refusal::RemovalsHandlerRequired,
            Refusal::ModuleRunning("x".into()),
            Refusal::HostsMayBeAlive("x".into()),
            Refusal::HereUnreadable("x".into()),
            Refusal::BackupWithoutStore("x".into()),
            Refusal::BackupDescriptionUnreadable("x".into()),
            Refusal::UndoFolderUnknown("/x".into()),
            Refusal::UndoFolderUsed("/x".into()),
            Refusal::UndoFolderOutOfOrder("/x".into()),
            Refusal::UndoFolderIncomplete {
                folder: "/x".into(),
                missing: "store.db".into(),
            },
            Refusal::StoreIdMismatch {
                restored: "a".into(),
                live: "b".into(),
                source: "s".into(),
                dir: "/x".into(),
            },
            Refusal::InterruptedInstall("x".into()),
            Refusal::VerifyFailed("x".into()),
            Refusal::PlaceFailed {
                detail: "x".into(),
                rolled_back: true,
            },
            Refusal::Io("x".into()),
            Refusal::FormatAhead {
                name: "store.db".into(),
                recorded: 40,
                readable: 34,
            },
            Refusal::RunUnknown("x".into()),
        ] {
            assert!(
                is_valid_code(&answer_code(&refusal, false)),
                "{refusal:?} -> {}",
                answer_code(&refusal, false)
            );
        }
    }
}
