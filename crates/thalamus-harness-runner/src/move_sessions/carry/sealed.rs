use rusqlite::Connection;
use std::{collections::BTreeSet, fs, io, path::Path};
use thalamus_harness_archive::{locator_address, part_address};
use thalamus_high_water::restore_install::{
    copy_tree, sync_dir, CarryFiles, Refusal, CLOSED_HISTORY,
};

const FOLDERS: &[&str] = &["objects", "logs", "heads"];

/// A part can be shared by sessions on either side of a harness change. Earlier parts
/// written by this module can also be named without a row in `closed_part`.
pub(super) fn addresses(
    db: &Connection,
    schema: &str,
    filter: &str,
) -> rusqlite::Result<BTreeSet<String>> {
    let rows = |sql: String| -> rusqlite::Result<Vec<String>> {
        db.prepare(&sql)?.query_map([], |r| r.get(0))?.collect()
    };
    let mut result = BTreeSet::new();
    for name in rows(format!(
        "SELECT part FROM {schema}.harness_runner_closed_session t WHERE {filter}"
    ))? {
        let address = part_address(&crate::runner::closed::files::part_name(&name))
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
        result.insert(address);
    }
    for locator in rows(format!(
        "SELECT json_extract(e.value,'$.locator')
           FROM {schema}.harness_runner_closed_session t, json_each(t.earlier) e
          WHERE ({filter}) AND json_extract(e.value,'$.store')='thalamus-harness'"
    ))? {
        let address = locator_address(&locator).ok_or_else(|| {
            rusqlite::Error::InvalidParameterName("invalid local sealed history locator".into())
        })?;
        result.insert(address.to_owned());
    }
    Ok(result)
}

pub(super) fn copy(
    files: &CarryFiles<'_>,
    discarded: &BTreeSet<String>,
    kept: &BTreeSet<String>,
    backup: &BTreeSet<String>,
) -> Result<u64, Refusal> {
    let from = files.live_dir.join(CLOSED_HISTORY);
    let into = files.staged.with_file_name(CLOSED_HISTORY);
    if files.same_store && !into.exists() {
        // An older same-store backup may not include an archive. All the files here
        // stay where they were in this case, even the ones the backup already knows.
        return Ok(0);
    }
    if !kept.is_empty() && !crate::private_fs::directory_chain(&from)? {
        return Err(Refusal::VerifyFailed(
            "the live sealed history folder is missing".into(),
        ));
    }
    let mut bytes = 0;
    for folder in FOLDERS {
        let from = from.join(folder);
        let into_kind = into.join(folder);
        for addr in discarded.difference(backup) {
            let path = into_kind.join(addr);
            if path.is_dir() {
                fs::remove_dir_all(path)?;
            }
        }
        for addr in kept {
            let path = from.join(addr);
            if !crate::private_fs::directory_chain(&path)? {
                continue;
            }
            mkdir(&into)?;
            mkdir(&into_kind)?;
            let to = into_kind.join(addr);
            if to.exists() {
                if backup.contains(addr) {
                    // Don't replace a part that another backup chat still needs with
                    // a different part. Neither copy can be renamed in the archives.
                    if !same_tree(&path, &to)? {
                        return Err(Refusal::VerifyFailed(format!(
                            "the two stores name different sealed histories at {addr}"
                        )));
                    }
                    continue;
                }
                fs::remove_dir_all(&to)?;
            }
            bytes += size(&path)?;
            copy_tree(&path, &to, &[], files.reporter)?;
        }
        if into_kind.exists() {
            sync_dir(&into_kind)?;
        }
    }
    if into.exists() {
        sync_dir(&into)?;
    }
    Ok(bytes)
}

fn mkdir(path: &Path) -> io::Result<()> {
    match crate::private_fs::create_dir(path) {
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => Ok(()),
        result => result,
    }
}

fn size(path: &Path) -> io::Result<u64> {
    let meta = path.symlink_metadata()?;
    if !meta.is_dir() {
        return Ok(meta.len());
    }
    let mut bytes = 0;
    for entry in path.read_dir()? {
        bytes += size(&entry?.path())?;
    }
    Ok(bytes)
}

fn same_tree(left: &Path, right: &Path) -> io::Result<bool> {
    if left.read_dir()?.count() != right.read_dir()?.count() {
        return Ok(false);
    }
    for child in left.read_dir()? {
        let child = child?;
        let other = right.join(child.file_name());
        let kind = child.file_type()?;
        let Ok(theirs) = other.symlink_metadata() else {
            return Ok(false);
        };
        if kind.is_dir() && theirs.is_dir() {
            if !same_tree(&child.path(), &other)? {
                return Ok(false);
            }
        } else if !kind.is_file() || !theirs.is_file() || !same_file(&child.path(), &other)? {
            return Ok(false);
        }
    }
    Ok(true)
}

fn same_file(left: &Path, right: &Path) -> io::Result<bool> {
    use std::io::{BufRead, BufReader};
    let (mut left, mut right) = (
        BufReader::new(fs::File::open(left)?),
        BufReader::new(fs::File::open(right)?),
    );
    loop {
        let (a, b) = (left.fill_buf()?, right.fill_buf()?);
        if a != b {
            return Ok(false);
        }
        let len = a.len();
        if len == 0 {
            return Ok(true);
        }
        left.consume(len);
        right.consume(len);
    }
}
