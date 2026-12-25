use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::{self, Read, Seek},
    path::Path,
};

use flate2::read::MultiGzDecoder;
use tar::{Archive, Entry, EntryType};
use thalamus_harness_support::private_fs;
use zip::ZipArchive;

use super::{disk, name_key, ArtifactId, ErrorCode, FailureCause, InstallError, Result};

pub(super) fn extract(
    mut verified: impl Read + Seek,
    stage: &Path,
    artifact: &ArtifactId,
    check_stage: impl Fn() -> Result<()>,
) -> Result<()> {
    if artifact.kind == "file" {
        check_stage()?;
        let path = stage.join(&artifact.entry);
        write_file(&mut verified, &path, true)?;
        return Ok(());
    }
    if artifact.kind == "zip" {
        return extract_zip(verified, stage, artifact, check_stage);
    }
    if !matches!(artifact.kind.as_str(), "tgz" | "tar.gz") {
        return Err(invalid("unsupported artifact kind"));
    }

    unpack_tar(verified, stage, Some(&artifact.entry), check_stage)
}

/// Unpack npm's tarball of a package into `folder`, which must be empty: npm keeps the files
/// under `package/`, and Node looks for them in the package's own folder.
pub(super) fn extract_package(
    verified: impl Read,
    folder: &Path,
    check_stage: impl Fn() -> Result<()>,
) -> Result<()> {
    unpack_tar(verified, folder, None, check_stage)
}

/// `entry` is the program in it, or `None` for a package.
fn unpack_tar(
    verified: impl Read,
    stage: &Path,
    entry: Option<&str>,
    check_stage: impl Fn() -> Result<()>,
) -> Result<()> {
    let expected = entry.unwrap_or("package.json");
    let mut archive = Archive::new(MultiGzDecoder::new(verified));
    let mut tree = BTreeMap::new();
    let mut pax = None;
    let mut found = false;
    // Raw iteration exposes extension headers instead of applying them before validation.
    for member in archive.entries().map_err(invalid)?.raw(true) {
        let mut member = member.map_err(invalid)?;
        let kind = member.header().entry_type();
        if kind == EntryType::XHeader && pax.is_none() {
            pax = Some(read_pax(&mut member)?);
            continue;
        }
        if !matches!(kind, EntryType::Regular | EntryType::Directory) {
            return Err(invalid(format!("disallowed tar entry type {kind:?}")));
        }
        let raw_name = member.path_bytes();
        let extension = pax.take().unwrap_or_default();
        if extension.size.is_some_and(|size| size != member.size()) {
            return Err(invalid("PAX entry size disagrees with its tar header"));
        }
        let name =
            std::str::from_utf8(extension.path.as_deref().unwrap_or(&raw_name)).map_err(invalid)?;
        let is_dir = kind == EntryType::Directory;
        let mut name = clean_name(name, is_dir)?;
        if entry.is_none() {
            name = match name.strip_prefix("package/") {
                Some(name) => name,
                None if is_dir && matches!(name, "" | "package") => continue,
                None => return Err(invalid(format!("{name:?} is outside package/"))),
            };
        }
        let is_entry = name == expected;
        let size = member.size();
        if is_dir && (size != 0 || is_entry) {
            return Err(invalid(
                "tar directory has data or is the expected executable",
            ));
        }
        check_stage()?;
        add_path(stage, name, is_dir, &mut tree)?;
        if !is_dir {
            let mode = member.header().mode().map_err(invalid)?;
            let executable = is_entry && entry.is_some() || mode & 0o111 != 0;
            let path = stage.join(name);
            if write_file(&mut member, &path, executable)? != size {
                return Err(invalid(format!("truncated tar entry {path:?}")));
            }
            found |= is_entry;
        }
    }

    if pax.is_some() {
        return Err(invalid("per-entry PAX header has no following member"));
    }
    // tar stops at the first zero header. Consume the second block and drain the
    // decoder to check the gzip trailer, refusing hidden data after the end marker.
    let mut gzip = archive.into_inner();
    let mut zeroes = [0; 8192];
    gzip.read_exact(&mut zeroes[..512]).map_err(invalid)?;
    if zeroes[..512] != [0; 512] {
        return Err(invalid("missing second zero block at end of tar"));
    }
    loop {
        let count = gzip.read(&mut zeroes).map_err(invalid)?;
        if count == 0 {
            break;
        }
        if zeroes[..count].iter().any(|byte| *byte != 0) {
            return Err(invalid("unexpected data after end of tar"));
        }
    }
    if !found {
        return Err(invalid(format!("missing expected tar entry {expected:?}")));
    }
    Ok(())
}

/// By the rules of the tar reader: plain files and folders under portable names, each once,
/// and the expected executable among them.
fn extract_zip(
    verified: impl Read + Seek,
    stage: &Path,
    artifact: &ArtifactId,
    check_stage: impl Fn() -> Result<()>,
) -> Result<()> {
    const KIND: u32 = 0o170_000;
    const FILE: u32 = 0o100_000;
    const DIRECTORY: u32 = 0o040_000;
    let mut archive = ZipArchive::new(verified).map_err(invalid)?;
    let mut tree = BTreeMap::new();
    let mut found = false;
    for index in 0..archive.len() {
        let mut member = archive.by_index(index).map_err(invalid)?;
        let is_dir = member.is_dir();
        let mode = member.unix_mode().unwrap_or_default();
        // An archive made on Windows has no kind here.
        let kind = if is_dir { DIRECTORY } else { FILE };
        if ![0, kind].contains(&(mode & KIND)) {
            return Err(invalid(format!("disallowed zip entry mode {mode:o}")));
        }
        let name = std::str::from_utf8(member.name_raw()).map_err(invalid)?;
        let name = clean_name(name, is_dir)?.to_owned();
        let is_entry = name == artifact.entry;
        let size = member.size();
        if is_dir && (size != 0 || is_entry) {
            return Err(invalid(
                "zip directory has data or is the expected executable",
            ));
        }
        check_stage()?;
        add_path(stage, &name, is_dir, &mut tree)?;
        if !is_dir {
            let path = stage.join(&name);
            if write_file(&mut member, &path, is_entry || mode & 0o111 != 0)? != size {
                return Err(invalid(format!("truncated zip entry {path:?}")));
            }
            found |= is_entry;
        }
    }
    if !found {
        return Err(invalid(format!(
            "missing expected zip entry {:?}",
            artifact.entry
        )));
    }
    Ok(())
}

#[derive(Default)]
struct Pax {
    path: Option<Vec<u8>>,
    size: Option<u64>,
}

fn read_pax<R: Read>(member: &mut Entry<'_, R>) -> Result<Pax> {
    if member.size() > 65_536 {
        return Err(invalid("per-entry PAX header exceeds 64 KiB"));
    }
    let fields = member
        .pax_extensions()
        .map_err(invalid)?
        .ok_or_else(|| invalid("invalid per-entry PAX header"))?;
    let mut keys = BTreeSet::new();
    let mut pax = Pax::default();
    for field in fields {
        let field = field.map_err(invalid)?;
        let key = field.key().map_err(invalid)?;
        if !keys.insert(key.to_owned()) {
            return Err(invalid("duplicate PAX key"));
        }
        match key {
            "path" => pax.path = Some(field.value_bytes().to_vec()),
            "size" => pax.size = Some(field.value().map_err(invalid)?.parse().map_err(invalid)?),
            "linkpath" => return Err(invalid("PAX links are not allowed")),
            key if key.starts_with("GNU.sparse.") || key == "SCHILY.filetype" => {
                return Err(invalid("PAX special files are not allowed"));
            }
            _ => (), // Metadata never changes permissions, ownership or timestamps on disk.
        }
    }
    Ok(pax)
}

fn clean_name(mut name: &str, directory: bool) -> Result<&str> {
    while let Some(relative) = name.strip_prefix("./") {
        name = relative;
    }
    if directory && matches!(name, "" | ".") {
        return Ok("");
    }
    if directory {
        name = name.strip_suffix('/').unwrap_or(name);
    }
    disk::check_relative(name).map_err(invalid)?;
    for part in name.split('/') {
        let stem = part
            .split('.')
            .next()
            .unwrap_or_default()
            .trim_end_matches(' ')
            .to_ascii_uppercase();
        if part
            .chars()
            .any(|ch| ch.is_control() || matches!(ch, '<' | '>' | '"' | '|' | '?' | '*'))
            || matches!(
                stem.as_str(),
                "CON" | "NUL" | "PRN" | "AUX" | "CONIN$" | "CONOUT$"
            )
            || stem
                .strip_prefix("COM")
                .or_else(|| stem.strip_prefix("LPT"))
                .is_some_and(|n| {
                    matches!(
                        n,
                        "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³"
                    )
                })
        {
            return Err(invalid(format!(
                "not a portable path in an archive: {name:?}"
            )));
        }
    }
    Ok(name)
}

struct Node {
    name: String,
    is_dir: bool,
    explicit: bool,
}

fn add_path(
    stage: &Path,
    full_name: &str,
    is_dir: bool,
    tree: &mut BTreeMap<Vec<String>, Node>,
) -> Result<()> {
    let mut key = Vec::new();
    let mut prefix_len = 0;
    for part in full_name.split('/') {
        prefix_len += part.len();
        key.push(name_key(part));
        let name = &full_name[..prefix_len];
        let explicit = prefix_len == full_name.len();
        let directory = !explicit || is_dir;
        let path = stage.join(name);
        if let Some(node) = tree.get_mut(&key) {
            if node.name != name || !node.is_dir || !directory || (node.explicit && explicit) {
                return Err(invalid(format!("duplicate or colliding path {name:?}")));
            }
            let metadata = fs::symlink_metadata(&path).map_err(invalid)?;
            if !private_fs::directory(&metadata) {
                return Err(invalid(format!(
                    "tar parent is not a real directory: {name:?}"
                )));
            }
            node.explicit |= explicit;
        } else {
            if directory && !name.is_empty() {
                private_fs::create_dir(&path).map_err(|why| {
                    let cause = FailureCause::of_io(&why, FailureCause::Internal);
                    invalid(why).because(cause)
                })?;
            }
            tree.insert(
                key.clone(),
                Node {
                    name: name.into(),
                    is_dir: directory,
                    explicit,
                },
            );
        }
        prefix_len += 1;
    }
    Ok(())
}

fn write_file(source: &mut impl Read, path: &Path, executable: bool) -> Result<u64> {
    let mut write = || -> io::Result<u64> {
        let mut file = private_fs::create_file(path)?;
        let count = io::copy(source, &mut file)?;
        #[cfg(unix)]
        if executable {
            use std::os::unix::fs::PermissionsExt;
            file.set_permissions(fs::Permissions::from_mode(0o700))?;
        }
        #[cfg(not(unix))]
        let _ = executable;
        Ok(count)
    };
    write().map_err(|why| {
        let cause = FailureCause::of_io(&why, FailureCause::Internal);
        InstallError::at(
            ErrorCode::InstallFailed,
            path,
            format!("cannot extract artifact: {why}"),
        )
        .because(cause)
    })
}

fn invalid(why: impl std::fmt::Display) -> InstallError {
    InstallError::new(
        ErrorCode::InstallFailed,
        format!("invalid artifact archive: {why}"),
    )
}
