//! The copy of this build's program that its holders and keepers run from.

use super::app_folder;
use std::fs::{self, File};
use std::io::{self, BufRead, BufReader};
use std::path::{Path, PathBuf};

#[cfg(test)]
pub(crate) mod tests;

/// Put `source` into `dir` under a name derived from `identity`, then remove everything else
/// in `dir` that `keep` doesn't ask to keep. Returns the program's path there.
///
/// A program in an app folder is copied with that folder, which keeps its name: macOS shows
/// it in its permission windows. On macOS the copy is no hard link, because macOS may name a
/// linked file by any of its paths, and then finds no app around it. Copying costs no space
/// on APFS, where both share their blocks.
///
/// The copy is completed under a temporary name and renamed into place, so a supervisor
/// already started from an earlier copy keeps its own inode. A copy that is there already is
/// used again when it has the same contents.
pub(super) fn pin_executable(
    source: &Path,
    dir: &Path,
    identity: &str,
    keep: &dyn Fn(&Path) -> bool,
) -> io::Result<PathBuf> {
    // The daemon may start the program by a link to it.
    let source = &fs::canonicalize(source)?;
    let mut name: String = identity
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect();
    let app = app_folder(source);
    if app.is_some() {
        name.push_str("-app");
    }
    if cfg!(windows) {
        name.push_str(".exe");
    }
    fs::create_dir_all(dir)?;
    let target = dir.join(&name);
    let partial = dir.join(format!(".{name}.{}", std::process::id()));
    remove(&partial);
    let program = match app {
        Some(app) => {
            let folder = Path::new(app.file_name().ok_or(io::ErrorKind::InvalidInput)?);
            fs::create_dir(&partial)?;
            copy_tree(app, &partial.join(folder))?;
            let inside = source.strip_prefix(app).map_err(io::Error::other)?;
            target.join(folder).join(inside)
        }
        None => {
            if !cfg!(windows) || fs::hard_link(source, &partial).is_err() {
                fs::copy(source, &partial)?;
            }
            target.clone()
        }
    };
    place(&partial, &target)?;
    for entry in fs::read_dir(dir)?.flatten() {
        if entry.file_name() != name.as_str() && !keep(&entry.path()) {
            remove(&entry.path());
        }
    }
    Ok(program)
}

/// Move `partial` to `target`, unless the same contents are there already. A holder from an
/// earlier process of this build may be running them: macOS would check a new copy again
/// before its first start, and Windows doesn't replace a program that runs.
fn place(partial: &Path, target: &Path) -> io::Result<()> {
    if same_tree(partial, target).unwrap_or(false) {
        remove(partial);
        return Ok(());
    }
    let mut placed = fs::rename(partial, target);
    if placed.is_err() && target.is_dir() {
        // A folder with something in it isn't replaced by a rename.
        let aside = partial.with_extension("replaced");
        remove(&aside);
        placed = fs::rename(target, &aside).and_then(|()| fs::rename(partial, target));
        remove(&aside);
    }
    if placed.is_err() {
        remove(partial);
    }
    placed
}

fn remove(path: &Path) {
    let folder = fs::symlink_metadata(path).is_ok_and(|found| found.is_dir());
    let _ = if folder {
        fs::remove_dir_all(path)
    } else {
        fs::remove_file(path)
    };
}

fn copy_tree(from: &Path, to: &Path) -> io::Result<()> {
    let kind = fs::symlink_metadata(from)?.file_type();
    if kind.is_dir() {
        fs::create_dir(to)?;
        for entry in fs::read_dir(from)? {
            let entry = entry?;
            copy_tree(&entry.path(), &to.join(entry.file_name()))?;
        }
        return Ok(());
    }
    #[cfg(unix)]
    if kind.is_symlink() {
        return std::os::unix::fs::symlink(fs::read_link(from)?, to);
    }
    fs::copy(from, to).map(drop)
}

/// Whether `left` and `right` hold the same files with the same contents.
fn same_tree(left: &Path, right: &Path) -> io::Result<bool> {
    let (a, b) = (fs::symlink_metadata(left)?, fs::symlink_metadata(right)?);
    if a.file_type() != b.file_type() {
        return Ok(false);
    }
    if a.is_symlink() {
        return Ok(fs::read_link(left)? == fs::read_link(right)?);
    }
    if !a.is_dir() {
        return Ok(a.permissions() == b.permissions() && same_contents(left, right)?);
    }
    let names = |dir: &Path| {
        let mut names = fs::read_dir(dir)?
            .map(|entry| Ok(entry?.file_name()))
            .collect::<io::Result<Vec<_>>>()?;
        names.sort();
        Ok::<_, io::Error>(names)
    };
    let within = names(left)?;
    if within != names(right)? {
        return Ok(false);
    }
    for name in within {
        if !same_tree(&left.join(&name), &right.join(&name))? {
            return Ok(false);
        }
    }
    Ok(true)
}

fn same_contents(left: &Path, right: &Path) -> io::Result<bool> {
    let left = File::open(left)?;
    let right = File::open(right)?;
    if left.metadata()?.len() != right.metadata()?.len() {
        return Ok(false);
    }
    let mut left = BufReader::new(left);
    let mut right = BufReader::new(right);
    loop {
        let a = left.fill_buf()?;
        let b = right.fill_buf()?;
        let len = a.len().min(b.len());
        if len == 0 {
            return Ok(a.is_empty() && b.is_empty());
        }
        if a[..len] != b[..len] {
            return Ok(false);
        }
        left.consume(len);
        right.consume(len);
    }
}
