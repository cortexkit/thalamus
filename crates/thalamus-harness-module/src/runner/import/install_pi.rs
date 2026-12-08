use super::{
    destination_exists, file_digest, host_unavailable, internal, not_found, source_changed,
    unreadable, unsupported, MoveHosts, Refusal, Snapshot,
};
use crate::runner::import::list::{self, pi};
use serde::Serialize;
use std::{
    fs::{self, File},
    io::{self, Read, Seek, SeekFrom, Write},
    path::Path,
};

pub(super) fn route(native: &str) -> Option<String> {
    uuid::Uuid::parse_str(native)
        .ok()
        .map(|id| format!("ses_{}", id.simple()))
}

#[derive(PartialEq, Serialize)]
struct Stamp {
    device: u64,
    inode: u64,
    size: u64,
    modified: std::time::SystemTime,
}

impl Stamp {
    fn read(file: &File) -> io::Result<Self> {
        let metadata = file.metadata()?;
        #[cfg(unix)]
        let (device, inode) = {
            use std::os::unix::fs::MetadataExt;
            (metadata.dev(), metadata.ino())
        };
        #[cfg(windows)]
        let (device, inode) = thalamus_harness::files::volume_identity(file)?;
        #[cfg(not(any(unix, windows)))]
        let (device, inode) = (0, 0);
        Ok(Self {
            device,
            inode,
            size: metadata.len(),
            modified: metadata.modified()?,
        })
    }
}

pub(super) fn snapshot(
    hosts: &dyn MoveHosts,
    location: &Path,
    native: &str,
    image: &Path,
) -> Result<Snapshot, Refusal> {
    let folders = fs::read_dir(location).map_err(|error| match error.kind() {
        io::ErrorKind::NotFound => not_found(),
        _ => host_unavailable(error),
    })?;
    let path = pi::install_candidate(folders, native)
        .map_err(host_unavailable)?
        .ok_or_else(not_found)?
        .map_err(unsupported)?;
    let mut source = File::open(&path).map_err(|error| match error.kind() {
        io::ErrorKind::NotFound => source_changed(),
        _ => unreadable(None),
    })?;
    let stamp = Stamp::read(&source).map_err(|_| unreadable(None))?;
    let mut output = File::options()
        .create_new(true)
        .read(true)
        .write(true)
        .open(image)
        .map_err(internal)?;
    copy_snapshot(&mut source, &mut output, stamp.size)?;
    output.sync_all().map_err(internal)?;
    let Some(header) = pi::read_header(image).filter(|header| header["id"] == native) else {
        return Err(source_changed());
    };
    let verdict = list::classify_pi(image, native, header["version"].as_u64(), stamp.size);
    if let Some(reason) = verdict.unsupported {
        return Err(unsupported(reason));
    }
    output.seek(SeekFrom::End(-1)).map_err(internal)?;
    let mut last = [0];
    output.read_exact(&mut last).map_err(internal)?;
    if last[0] != b'\n' {
        return Err(source_changed());
    }
    let folder = header["cwd"].as_str().unwrap_or_default().into();
    let rows = hosts
        .import_pi_rows(image, native)
        .map_err(|error| unreadable(Some(error)))?;
    let check = move || -> Result<_, Refusal> {
        if File::open(&path)
            .and_then(|current| Stamp::read(&current))
            .ok()
            .as_ref()
            != Some(&stamp)
        {
            return Err(source_changed());
        }
        serde_json::to_value(stamp).map_err(internal)
    };
    Ok(Snapshot {
        folder,
        rows,
        check: Box::new(check),
    })
}

fn copy_snapshot(source: &mut File, output: &mut File, mut remaining: u64) -> Result<(), Refusal> {
    let mut buffer = [0; 64 * 1024];
    while remaining != 0 {
        let len = remaining.min(buffer.len() as u64) as usize;
        source
            .read_exact(&mut buffer[..len])
            .map_err(|error| match error.kind() {
                io::ErrorKind::UnexpectedEof => source_changed(),
                _ => unreadable(None),
            })?;
        output.write_all(&buffer[..len]).map_err(internal)?;
        remaining -= len as u64;
    }
    Ok(())
}

pub(super) fn exists(path: &Path) -> Result<bool, Refusal> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(host_unavailable(error)),
    }
}

pub(super) fn place(image: &Path, target: &Path, digest: &str, retry: bool) -> Result<(), Refusal> {
    if retry && exists(target)? {
        if !fs::symlink_metadata(target)
            .map_err(host_unavailable)?
            .is_file()
            || file_digest(target).map_err(host_unavailable)?.0 != digest
        {
            return Err(destination_exists());
        }
        return Ok(());
    }
    if retry && file_digest(image).map_err(internal)?.0 != digest {
        return Err(internal("prepared Pi journal checksum mismatch"));
    }
    fs::create_dir_all(
        target
            .parent()
            .ok_or_else(|| internal("missing Pi journal directory"))?,
    )
    .map_err(host_unavailable)?;
    fs::hard_link(image, target).map_err(|error| match error.kind() {
        io::ErrorKind::AlreadyExists => destination_exists(),
        _ => host_unavailable(error),
    })?;
    fs::remove_file(image).map_err(host_unavailable)
}
