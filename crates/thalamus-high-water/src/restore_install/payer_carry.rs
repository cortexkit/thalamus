//! Prepare payer snapshots alongside the files exchanged by a restore. Only the
//! running module writes payer rows; the command never changes either database.

use super::{
    check_chains, copy_file, copy_tree, create_private_dir, here_store, integrity_problems,
    namespace_versions, open_read_only, placing, progress, sync_dir, sync_file, tree_size,
    with_suffix, write_marker, Companion, Refusal, PAYER_DIR, PAYER_FILE,
};
use rusqlite::{backup::StepResult, Connection};
use serde::{Deserialize, Serialize};
use std::{fs, io, path::Path, path::PathBuf, time::Duration};

/// Folder of numbered payer snapshots beside `payer.db`.
pub const PAYER_CARRIED: &str = "carried";

/// Which rows to take from one carried snapshot.
#[derive(Deserialize, Serialize)]
pub struct PayerCarry {
    /// Carry only records with a higher sequence number.
    pub after_seq: i64,
    /// A full placement keeps declarations even for sessions without a bill yet.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub all_sessions: bool,
}

/// Published snapshot directories in their import order. Incomplete staging and
/// snapshots retired by the importer never have numeric names.
pub fn pending_payer_carries(carried: &Path) -> io::Result<Vec<(u64, PathBuf)>> {
    let entries = match fs::read_dir(carried) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };
    let mut pending = Vec::new();
    for entry in entries {
        let entry = entry?;
        if let Some(number) = entry
            .file_name()
            .to_str()
            .and_then(|name| name.parse::<u64>().ok().filter(|n| n.to_string() == name))
        {
            pending.push((number, entry.path()));
        }
    }
    pending.sort_unstable_by_key(|(number, _)| *number);
    Ok(pending)
}

fn highest(db: &Connection) -> rusqlite::Result<i64> {
    db.query_row(
        "SELECT coalesce(max(seq), 0) FROM payer_record",
        [],
        |row| row.get(0),
    )
}

pub(super) fn staged_seq(payer: &Path) -> Result<i64, Refusal> {
    let path = payer.join(PAYER_FILE);
    if !placing::present(&path) {
        return Ok(0);
    }
    highest(&open_read_only(&path).map_err(|error| unreadable(&path, error))?)
        .map_err(|error| unreadable(&path, error))
}

fn unreadable(path: &Path, error: impl std::fmt::Display) -> Refusal {
    Refusal::PayerUnreadable(format!("payer store {}: {error}", path.display()))
}

pub(super) fn journals(path: &Path) -> Vec<(&'static str, PathBuf)> {
    ["-wal", "-journal"]
        .into_iter()
        .map(|suffix| (suffix, with_suffix(path, suffix)))
        .filter(|(_, file)| placing::present(file))
        .collect()
}

pub(super) fn check_here(path: &Path, companion: &Companion<'_>) -> Result<(), Refusal> {
    match path.symlink_metadata() {
        Ok(meta) if meta.is_file() => {}
        Ok(_) => return Err(unreadable(path, "expected a regular file")),
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(unreadable(path, error)),
    }
    let check = |db: &Connection| {
        let versions = namespace_versions(db).map_err(|error| unreadable(path, error))?;
        check_chains(&companion.chains, &versions)?;
        highest(db).map_err(|error| unreadable(path, error))?;
        if let Some(problems) = integrity_problems(db).map_err(|error| unreadable(path, error))? {
            return Err(unreadable(path, problems));
        }
        Ok(())
    };
    let here = here_store::open(path).map_err(|error| unreadable(path, error))?;
    check(&here.db)
}

/// An immutable connection cannot see a WAL. Recover journals only on private
/// scratch files, so even `--check` leaves the stopped store byte-for-byte unchanged.
fn read_live(
    path: &Path,
    work: &Path,
    reporter: &progress::SharedReporter,
) -> Result<(Connection, u64), Refusal> {
    let journals = journals(path);
    if journals.is_empty() {
        return open_read_only(path)
            .map(|db| (db, 0))
            .map_err(|error| unreadable(path, error));
    }
    let raw = work.join("payer-with-journals.db");
    copy_file(path, &raw, reporter)?;
    let mut bytes = fs::metadata(path)?.len();
    for (suffix, file) in journals {
        copy_file(&file, &with_suffix(&raw, suffix), reporter)?;
        bytes += fs::metadata(&file)?.len();
    }
    let db = Connection::open(&raw).map_err(|error| unreadable(path, error))?;
    cortexkit_store::prepare_sqlite_connection(&db).map_err(|error| unreadable(path, error))?;
    Ok((db, bytes))
}

fn private_dir(path: &Path) -> io::Result<()> {
    match create_private_dir(path) {
        Err(error)
            if error.kind() == io::ErrorKind::AlreadyExists
                && path.symlink_metadata()?.is_dir() =>
        {
            Ok(())
        }
        result => result,
    }
}

fn new_work(path: &Path) -> io::Result<()> {
    // An interruption before the exchange can leave these scratch files in the undo source.
    match fs::remove_dir_all(path) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error),
        _ => {}
    }
    create_private_dir(path)
}

/// Work is on the exchange's volume. A numbered snapshot only becomes visible once
/// both its database and descriptor are durable.
struct Copies<'a> {
    payer: &'a Path,
    work: &'a Path,
    next: u64,
    published: &'a mut Vec<PathBuf>,
}

impl Copies<'_> {
    fn publish(&mut self, snapshot: &Path) -> Result<u64, Refusal> {
        let bytes = tree_size(snapshot, &[])?;
        let carried = self.payer.join(PAYER_CARRIED);
        private_dir(self.payer)?;
        private_dir(&carried)?;
        let placed = carried.join(self.next.to_string());
        fs::rename(snapshot, &placed)?;
        self.published.push(placed);
        sync_dir(&carried)?;
        sync_dir(self.payer)?;
        sync_dir(
            self.payer
                .parent()
                .expect("payer is inside the exchange folder"),
        )?;
        self.next = self
            .next
            .checked_add(1)
            .ok_or_else(|| Refusal::Io("payer snapshot numbers exhausted".into()))?;
        Ok(bytes)
    }

    fn pending(
        &mut self,
        from: &Path,
        reporter: &progress::SharedReporter,
    ) -> Result<u64, Refusal> {
        let mut bytes = 0;
        let staged = self.work.join("snapshot");
        for (_, pending) in pending_payer_carries(&from.join(PAYER_CARRIED))? {
            if !pending.symlink_metadata()?.is_dir() {
                return Err(unreadable(&pending, "expected a snapshot directory"));
            }
            copy_tree(&pending, &staged, &[], reporter)?;
            bytes += self.publish(&staged)?;
        }
        Ok(bytes)
    }

    fn snapshot(
        &mut self,
        path: &Path,
        after_seq: i64,
        companion: Option<&Companion<'_>>,
        reporter: &progress::SharedReporter,
    ) -> Result<u64, Refusal> {
        let (mut source, scratch) = read_live(path, self.work, reporter)?;
        if let Some(companion) = companion {
            let versions = namespace_versions(&source).map_err(|error| unreadable(path, error))?;
            check_chains(&companion.chains, &versions)?;
        }
        let all_sessions = companion.is_some();
        if highest(&source).map_err(|error| unreadable(path, error))? <= after_seq {
            let declarations = all_sessions
                && source
                    .query_row("SELECT EXISTS(SELECT 1 FROM payer_session)", [], |row| {
                        row.get::<_, bool>(0)
                    })
                    .map_err(|error| unreadable(path, error))?;
            if !declarations {
                return Ok(scratch);
            }
        }
        if let Some(problems) = progress::conn_phase(&mut source, reporter, integrity_problems)
            .map_err(|error| unreadable(path, error))?
        {
            return Err(unreadable(path, problems));
        }
        let staged = self.work.join("snapshot");
        create_private_dir(&staged)?;
        let target_path = staged.join(PAYER_FILE);
        {
            let failed = |error| unreadable(path, error);
            let mut target = Connection::open(&target_path).map_err(failed)?;
            let page_size: i64 = source
                .pragma_query_value(None, "page_size", |r| r.get(0))
                .map_err(failed)?;
            let page_count: i64 = source
                .pragma_query_value(None, "page_count", |r| r.get(0))
                .map_err(failed)?;
            let page_size = page_size as u64;
            progress::lock(reporter).begin(progress::BYTES, Some(page_size * page_count as u64));
            {
                let backup = rusqlite::backup::Backup::new(&source, &mut target).map_err(failed)?;
                loop {
                    let step = backup.step(128).map_err(failed)?;
                    let pages = backup.progress();
                    let copied = (pages.pagecount - pages.remaining).max(0) as u64;
                    progress::lock(reporter).report(copied * page_size);
                    match step {
                        StepResult::Done => break,
                        StepResult::More => {}
                        _ => std::thread::sleep(Duration::from_millis(1)),
                    }
                }
            }
            // A carried snapshot must be readable without any journals beside it.
            target
                .pragma_update(None, "journal_mode", "DELETE")
                .map_err(failed)?;
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&target_path, fs::Permissions::from_mode(0o600))?;
        }
        #[cfg(windows)]
        broca_owner_only::repair(&target_path)?;
        sync_file(&target_path)?;
        let marker = serde_json::to_vec(&PayerCarry {
            after_seq,
            all_sessions,
        })
        .expect("payer cutoff serializes");
        write_marker(&staged, "from.json", &marker)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let marker = staged.join("from.json");
            fs::set_permissions(&marker, fs::Permissions::from_mode(0o600))?;
            sync_file(&marker)?;
        }
        Ok(scratch + self.publish(&staged)?)
    }
}

pub(super) fn stage(
    from: &Path,
    payer: &Path,
    exchange_work: &Path,
    after_seq: i64,
    companion: Option<&Companion<'_>>,
    reporter: &progress::SharedReporter,
    published: &mut Vec<PathBuf>,
) -> Result<u64, Refusal> {
    let work = exchange_work.join(".payer-work");
    new_work(&work)?;
    let result = (|| {
        let next = pending_payer_carries(&payer.join(PAYER_CARRIED))?
            .last()
            .map_or(0, |(number, _)| *number)
            .checked_add(1)
            .ok_or_else(|| Refusal::Io("payer snapshot numbers exhausted".into()))?;
        let mut copies = Copies {
            payer,
            work: &work,
            next,
            published,
        };
        let pending = copies.pending(from, reporter)?;
        let db = from.join(PAYER_FILE);
        let snapshot = match db.symlink_metadata() {
            Ok(meta) if meta.is_file() => copies.snapshot(&db, after_seq, companion, reporter)?,
            Ok(_) => return Err(unreadable(&db, "expected a regular file")),
            Err(error) if error.kind() == io::ErrorKind::NotFound => 0,
            Err(error) => return Err(unreadable(&db, error)),
        };
        Ok(pending + snapshot)
    })();
    let cleaned = fs::remove_dir_all(&work);
    let copied = result?;
    cleaned?;
    Ok(copied)
}

pub(super) struct UndoCarry {
    pub payer_seq: Option<i64>,
    pub bytes: u64,
    published: Vec<PathBuf>,
    payer: PathBuf,
    had_payer: bool,
    had_carried: bool,
}

impl UndoCarry {
    pub(super) fn discard(self) {
        let remove = |path: &Path, result: io::Result<()>| {
            if let Err(error) = result {
                if error.kind() != io::ErrorKind::NotFound {
                    cortexkit_cli_output::errln!(
                        "Could not remove the staged billing snapshot at {}: {error}",
                        path.display()
                    );
                }
            }
        };
        for path in self.published {
            remove(&path, fs::remove_dir_all(&path));
        }
        let carried = self.payer.join(PAYER_CARRIED);
        if !self.had_carried {
            remove(&carried, fs::remove_dir(&carried));
        } else {
            remove(&carried, sync_dir(&carried));
        }
        if !self.had_payer {
            remove(&self.payer, fs::remove_dir(&self.payer));
        } else {
            remove(&self.payer, sync_dir(&self.payer));
        }
    }
}

pub(super) fn stage_undo(
    live: &Path,
    destination: &Path,
    earlier: &placing::Plan,
    reporter: &progress::SharedReporter,
) -> Option<UndoCarry> {
    let after_seq = earlier.payer_seq?;
    let payer = destination.join(PAYER_DIR);
    let from = live.join(PAYER_DIR);
    let had_payer = placing::present(&payer);
    let had_carried = placing::present(&payer.join(PAYER_CARRIED));
    // The destination may itself be the result of a running placement that left
    // committed WAL frames. Record the cutoff for a possible undo in the other direction.
    let work = destination.join(".payer-cutoff");
    let cutoff = (|| {
        let db = payer.join(PAYER_FILE);
        if !placing::present(&db) {
            return Ok(0);
        }
        new_work(&work)?;
        let seq = read_live(&db, &work, reporter)
            .and_then(|(db, _)| highest(&db).map_err(|error| unreadable(&payer, error)));
        let cleaned = fs::remove_dir_all(&work);
        let seq = seq?;
        cleaned?;
        Ok(seq)
    })();
    let payer_seq = cutoff
        .map_err(|error: Refusal| {
            cortexkit_cli_output::errln!(
                "Could not record the payer cutoff for {}: {error}",
                payer.display()
            );
        })
        .ok();
    let mut published = Vec::new();
    let bytes = match stage(
        &from,
        &payer,
        destination,
        after_seq,
        None,
        reporter,
        &mut published,
    ) {
        Ok(bytes) => bytes,
        Err(error) => {
            cortexkit_cli_output::errln!("Undo is continuing without copying all billing rows from {}: {error}. Inspect the payer store set aside by this undo.", from.display());
            published
                .iter()
                .filter_map(|path| tree_size(path, &[]).ok())
                .sum()
        }
    };
    Some(UndoCarry {
        payer_seq,
        bytes,
        published,
        payer,
        had_payer,
        had_carried,
    })
}
