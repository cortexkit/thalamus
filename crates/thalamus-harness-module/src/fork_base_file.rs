//! The private file a gateway saves a fork's base in, whatever the provider's format: one
//! line of JSON metadata, then the request body byte for byte.
use serde::{de::DeserializeOwned, Serialize};
use std::{
    fs::{File, OpenOptions},
    io::{self, BufRead, BufReader, BufWriter, Read, Write},
    path::Path,
};

/// Write `metadata` and `body` and publish them at `path`, which must not exist yet, only
/// once they are complete: with mode 0600, or an owner-only ACL on Windows.
/// `before_publish` runs right before that.
pub(crate) fn publish(
    path: &Path,
    metadata: &impl Serialize,
    body: &[u8],
    before_publish: impl FnOnce(),
) -> io::Result<()> {
    let dir = folder(path)?;
    let file = written(dir, metadata, body)?;
    before_publish();
    file.persist_noclobber(path)?;
    settle(dir, path)
}

/// [`publish`], replacing a file already at `path`.
pub(crate) fn replace(path: &Path, metadata: &impl Serialize, body: &[u8]) -> io::Result<()> {
    let dir = folder(path)?;
    written(dir, metadata, body)?.persist(path)?;
    settle(dir, path)
}

fn folder(path: &Path) -> io::Result<&Path> {
    path.parent()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "no session folder"))
}

fn written(
    dir: &Path,
    metadata: &impl Serialize,
    body: &[u8],
) -> io::Result<tempfile::NamedTempFile<File>> {
    let mut file = crate::private_fs::temp_file_in(dir)?;
    {
        let mut writer = BufWriter::new(&mut file);
        serde_json::to_writer(&mut writer, metadata)?;
        writer.write_all(b"\n")?;
        writer.write_all(body)?;
        writer.flush()?;
    }
    file.as_file().sync_all()?;
    Ok(file)
}

/// Make the new name last through a crash; a file whose name may not is taken back.
#[cfg(unix)]
fn settle(dir: &Path, path: &Path) -> io::Result<()> {
    if let Err(error) = File::open(dir).and_then(|dir| dir.sync_all()) {
        let _ = std::fs::remove_file(path);
        return Err(error);
    }
    Ok(())
}

#[cfg(not(unix))]
fn settle(_dir: &Path, _path: &Path) -> io::Result<()> {
    Ok(())
}

/// The metadata and the body saved at `path`, refused unless the body is as long as
/// `body_len` says the metadata recorded.
pub(crate) fn read<M: DeserializeOwned>(
    path: &Path,
    body_len: impl FnOnce(&M) -> usize,
) -> io::Result<(M, Vec<u8>)> {
    let mut file = BufReader::new(open_private(path)?);
    let mut line = Vec::new();
    file.read_until(b'\n', &mut line)?;
    let metadata: M = serde_json::from_slice(&line)?;
    let mut body = Vec::new();
    file.read_to_end(&mut body)?;
    if body.len() != body_len(&metadata) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "base body length doesn't match",
        ));
    }
    Ok((metadata, body))
}

/// `path` opened for reading, refused unless it is a regular file only its owner can read
/// (the forks' saved bases, and the saved state of a Claude Code session kept warm).
pub(crate) fn open_private(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
        options.custom_flags(FILE_FLAG_OPEN_REPARSE_POINT);
    }
    let file = options.open(path)?;
    let metadata = file.metadata()?;
    let private = metadata.is_file();
    #[cfg(unix)]
    let private = {
        use std::os::unix::fs::MetadataExt;
        private
            && metadata.uid() == rustix::process::geteuid().as_raw()
            && metadata.mode() & 0o077 == 0
    };
    #[cfg(windows)]
    let private = {
        use std::os::windows::fs::MetadataExt;
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
        private && metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT == 0
    };
    if !private {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "not a private regular file",
        ));
    }
    Ok(file)
}
