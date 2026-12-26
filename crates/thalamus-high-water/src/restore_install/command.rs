//! `restore <folder>`: take a backup's folder into use, and `restore --undo <folder>`: go
//! back. The names, the flags and the JSON answer are the same for every module, since the
//! backup service calls them.
//!
//! The backup service restores each entry of a module's catalog into the folder and
//! describes them in `restore.json`. A folder without that file has one folder for each
//! entry, named after it.

use super::{Backup, Fault, Module, Placed, Refusal, Request, Seen, STORE_FILE};
use serde::Deserialize;
use serde_json::json;
use std::ffi::OsString;
use std::fs;
use std::path::{Component, Path, PathBuf};

pub const RESTORE: &str = "restore";
const DESCRIPTION_FILE: &str = "restore.json";
const DESCRIPTION_FORMAT: &str = "engram-restore/v1";
/// How deep below an entry's folder its database may lie.
const DEEPEST: usize = 8;

/// The ids of a module's entries in the backup catalog.
#[derive(Debug, Clone, Copy)]
pub struct Entries<'a> {
    pub store: &'a str,
    pub removals: &'a str,
    pub closed_history: &'a str,
    pub payer: &'a str,
}

/// `restore.json`, as far as it is needed. Members that aren't named here are the backup
/// service's own.
#[derive(Debug, Default, Deserialize)]
struct Description {
    format: String,
    #[serde(default)]
    module: Option<String>,
    #[serde(default)]
    computer: Option<Computer>,
    /// Whether the backup was made on this computer. Nothing depends on it: a backup is
    /// older than what its computer did since, also when that is this one. So either way the
    /// next start sends no message that was still waiting in the backup.
    #[serde(default, rename = "this_computer")]
    _this_computer: Option<bool>,
    #[serde(default)]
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
enum Asked {
    TakeOver {
        folder: PathBuf,
        replace: bool,
        check: bool,
    },
    Undo(PathBuf),
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Parsed {
    asked: Asked,
    into: PathBuf,
}

fn parse(args: Vec<OsString>, default_dir: &Path) -> Result<Parsed, Refusal> {
    fn usage<T>(why: &str) -> Result<T, Refusal> {
        Err(Refusal::Usage(why.into()))
    }
    let (mut folder, mut undo, mut into) = (None, None, None);
    let (mut check, mut replace, mut json) = (false, false, false);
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
    let asked = match (folder, undo) {
        (Some(folder), None) => Asked::TakeOver {
            folder,
            replace,
            check,
        },
        (None, Some(folder)) if !check && !replace => Asked::Undo(folder),
        (None, Some(_)) => return usage("--undo goes with neither --check nor --replace"),
        (Some(_), Some(_)) => return usage("--undo takes the undo folder and no other"),
        (None, None) => return usage("the backup's folder is required"),
    };
    Ok(Parsed {
        asked,
        into: into.unwrap_or_else(|| default_dir.to_path_buf()),
    })
}

/// Run `restore` with the arguments after its name. Answers the exit code: 0 placed or would
/// be placed, 1 refused, 2 a wrong call. `usage` is what a wrong call prints; `marker` is
/// the one of [`super::install_with_marker`].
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
    let parsed = match parse(args, &module.default_dir) {
        Ok(parsed) => parsed,
        Err(refusal) => {
            refused(module, &refusal, &seen, as_json);
            eprintln!("{usage}");
            return 2;
        }
    };
    let mut computer = None;
    let result = (|| {
        // Before anything is read or opened: a surviving host may write to these files.
        if let Some(check) = module.check_placement {
            check(&parsed.into)?;
        }
        match &parsed.asked {
            Asked::Undo(folder) => {
                super::undo(module, &parsed.into, folder, &mut seen, Fault::None).map(Some)
            }
            Asked::TakeOver {
                folder,
                replace,
                check,
            } => {
                let mut located = locate(module, entries, folder)?;
                if let Some(path) = &located.missing_closed_history {
                    eprintln!(
                        "{} restore: the backup names {}, but it has no folder there; the {} folder in the data directory stays as it is",
                        module.binary,
                        path.display(),
                        super::CLOSED_HISTORY
                    );
                }
                computer = located.computer.take();
                located.backup.replace = *replace;
                located.backup.check = *check;
                let request = Request {
                    scratch: located.store,
                    into: parsed.into.clone(),
                };
                super::restore(
                    module,
                    &request,
                    &located.backup,
                    &mut seen,
                    Fault::None,
                    marker,
                )
            }
        }
    })();
    match result {
        Ok(placed) => {
            let undone = matches!(parsed.asked, Asked::Undo(_));
            answered(module, placed.as_ref(), undone, &seen, computer, as_json);
            0
        }
        Err(refusal) => {
            refused(module, &refusal, &seen, as_json);
            1
        }
    }
}

fn refused(module: &Module<'_>, refusal: &Refusal, seen: &Seen, as_json: bool) {
    eprintln!(
        "{} {RESTORE}: refused: {}: {refusal}",
        module.binary,
        refusal.code()
    );
    if as_json {
        print_json(
            json!({"result": "refused", "code": refusal.code(),
            "sentence": refusal.sentence()}),
            seen,
        );
    }
}

fn answered(
    module: &Module<'_>,
    placed: Option<&Placed>,
    undone: bool,
    seen: &Seen,
    computer: Option<String>,
    as_json: bool,
) {
    let sentence = sentence(placed.is_some(), undone, seen, computer.as_deref());
    if as_json {
        // The codes stand for the sentence, so that an app can say it in its own words.
        let answer = match placed {
            Some(placed) => json!({"result": "placed",
                "code": if undone { "undone" } else { "placed_waiting_not_sent" },
                "sentence": sentence, "undo": placed.undo.display().to_string()}),
            None => json!({"result": "would_place", "code": "would_place_waiting_not_sent",
                "sentence": sentence}),
        };
        print_json(answer, seen);
        return;
    }
    println!("{sentence}");
    if let Some(placed) = placed {
        println!(
            "{} {RESTORE}: the files from before are in {folder}; to go back, stop the module and run: {} {RESTORE} --undo {folder}",
            module.binary,
            module.binary,
            folder = placed.undo.display(),
        );
        if let Some(detail) = &placed.live_unreadable {
            println!(
                "{} {RESTORE}: the store from before could not be read ({detail})",
                module.binary
            );
        }
    }
}

/// Always the last line, on one line.
fn print_json(mut answer: serde_json::Value, seen: &Seen) {
    let counted = |count: Option<u64>| match count {
        Some(count) => json!([{"what": "chats", "count": count}]),
        None => json!([]),
    };
    answer["comes_back"] = counted(seen.comes_back);
    answer["here_now"] = counted(seen.here_now);
    if let Some(bytes) = seen.needs_bytes {
        answer["needs_bytes"] = json!(bytes);
    }
    println!("{answer}");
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
    let store = entry(entries.store)?.ok_or_else(|| missing(entries.store))?;
    let store = database(&store, STORE_FILE)?.ok_or_else(|| missing(STORE_FILE))?;
    let payer = match entry(entries.payer)? {
        Some(path) => {
            Some(database(&path, super::PAYER_FILE)?.ok_or_else(|| missing(super::PAYER_FILE))?)
        }
        None => None,
    };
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
    let description: Description =
        serde_json::from_slice(&bytes).map_err(|error| unreadable(error.to_string()))?;
    if description.format != DESCRIPTION_FORMAT {
        return Err(unreadable(format!(
            "its format is {:?}, not {DESCRIPTION_FORMAT:?}",
            description.format
        )));
    }
    match &description.module {
        Some(named) if named != module.module_id => Err(unreadable(format!(
            "it describes the backup of {named}, not of {}",
            module.module_id
        ))),
        _ => Ok(Some(description)),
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
            Self::NamespaceAhead { .. } => {
                "The backup was made by a newer version, so update CortexKit first."
            }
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
            Self::LiveStoreHasChats(Some(count)) => {
                return match count {
                    1 => "There is 1 chat on this computer already, which would be set aside.".into(),
                    count => format!(
                        "There are {count} chats on this computer already, which would be set aside."
                    ),
                };
            }
            Self::LiveStoreHasChats(None) => {
                "The chats on this computer can't be counted, and they would be set aside."
            }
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
        ] {
            let refusal = parse(args(wrong), live).unwrap_err();
            assert_eq!(refusal.code(), "usage", "{wrong:?}");
        }
    }

    const ENTRIES: Entries<'static> = Entries {
        store: "demo/store",
        removals: "demo/removals",
        closed_history: "demo/closed-history",
        payer: "demo/payer",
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
            removals: None,
            chats: None,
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

    #[test]
    fn a_person_is_told_what_happens_to_the_chats() {
        let seen = Seen {
            comes_back: Some(312),
            here_now: Some(1),
            needs_bytes: None,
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
}
