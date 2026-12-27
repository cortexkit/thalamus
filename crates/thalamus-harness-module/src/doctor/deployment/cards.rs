use super::super::{causes::Problem, path_value, within, Paths, Targets};
use crate::config::Deployment;
use cortexkit_doctor::{Finding, Mode};
use sha2::{Digest, Sha256};
use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, Read};
use std::path::{Component, Path};

const SUMS: &str = "SHA256SUMS";

pub(super) fn check(paths: &Paths, deployment: &Deployment, mode: Mode, out: &mut Vec<Finding>) {
    let mut missing = Targets::default();
    let mut altered = Targets::default();
    let folders = deployment.artifact_folders();
    for path in &folders {
        let entry = || [("path", path_value(path, paths.category(path)))];
        match fs::metadata(path) {
            Ok(meta) if meta.is_dir() => {
                if mode == Mode::Full {
                    match seal_matches(path) {
                        Ok(true) => (),
                        result => {
                            altered.push(entry());
                            if result.is_ok()
                                || result
                                    .is_err_and(|error| error.kind() == io::ErrorKind::NotFound)
                            {
                                altered.cause(Problem::InstallationDamaged);
                            }
                        }
                    }
                }
            }
            result => {
                missing.push(entry());
                if result.is_ok()
                    || result.is_err_and(|error| error.kind() == io::ErrorKind::NotFound)
                {
                    missing.cause(Problem::InstallationDamaged);
                }
            }
        }
    }
    missing.report(out, "plugin.folder_missing");
    altered.report(out, "plugin.folder_altered");
}

fn seal_matches(folder: &Path) -> io::Result<bool> {
    let folder = folder.canonicalize()?;
    match fs::symlink_metadata(folder.join(SUMS)) {
        Ok(_) => (),
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(true),
        Err(error) => return Err(error),
    }
    let mut sums = BufReader::new(open_member(&folder, Path::new(SUMS))?);
    let mut line = Vec::new();
    let mut entries = 0;
    loop {
        line.clear();
        if sums.by_ref().take(8192).read_until(b'\n', &mut line)? == 0 {
            break;
        }
        let Some((digest, path)) = sum_entry(&line) else {
            return Ok(false);
        };
        let mut hasher = Sha256::new();
        io::copy(&mut open_member(&folder, path)?, &mut hasher)?;
        if !format!("{:x}", hasher.finalize()).eq_ignore_ascii_case(digest) {
            return Ok(false);
        }
        entries += 1;
    }
    Ok(entries > 0)
}

fn sum_entry(bytes: &[u8]) -> Option<(&str, &Path)> {
    let line = std::str::from_utf8(bytes)
        .ok()?
        .trim_end_matches(['\r', '\n']);
    let digest = line.get(..64)?;
    if !digest.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    let name = line.get(64..)?.strip_prefix(' ')?;
    let path = Path::new(name.strip_prefix([' ', '*'])?);
    if path.as_os_str().is_empty()
        || !path
            .components()
            .all(|part| matches!(part, Component::Normal(_) | Component::CurDir))
    {
        return None;
    }
    Some((digest, path))
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn open_member(folder: &Path, path: &Path) -> io::Result<File> {
    use rustix::fs::{open, openat, Mode, OFlags};

    const READ: OFlags = OFlags::RDONLY
        .union(OFlags::CLOEXEC)
        .union(OFlags::NOFOLLOW)
        .union(OFlags::NONBLOCK);
    let resolved = within(&folder.join(path), folder)?;
    let path = resolved.strip_prefix(folder).map_err(io::Error::other)?;
    // Follow an internal link only to its resolved name. The opens below stay
    // relative to directory handles even if a component is replaced afterward.
    let mut dir = open(folder, READ | OFlags::DIRECTORY, Mode::empty())?;
    let mut parts = path
        .components()
        .filter_map(|part| match part {
            Component::Normal(name) => Some(name),
            _ => None,
        })
        .peekable();
    while let Some(name) = parts.next() {
        if parts.peek().is_some() {
            dir = openat(&dir, name, READ | OFlags::DIRECTORY, Mode::empty())?;
        } else {
            let file = File::from(openat(&dir, name, READ, Mode::empty())?);
            if file.metadata()?.is_file() {
                return Ok(file);
            }
        }
    }
    Err(io::Error::from(io::ErrorKind::InvalidInput))
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn open_member(folder: &Path, path: &Path) -> io::Result<File> {
    use super::super::open_regular;
    open_regular(&within(&folder.join(path), folder)?)
}
