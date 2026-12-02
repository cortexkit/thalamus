use std::{
    fs,
    fs::File,
    io,
    path::{Path, PathBuf},
};

pub(crate) fn regular(metadata: &fs::Metadata) -> bool {
    metadata.is_file() && not_reparse(metadata)
}

pub(crate) fn directory(metadata: &fs::Metadata) -> bool {
    metadata.is_dir() && not_reparse(metadata)
}

fn not_reparse(_metadata: &fs::Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
        if _metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return false;
        }
    }
    true
}

/// Do not follow a link at the final component or block opening a substituted FIFO.
pub(crate) fn open_regular(path: &Path) -> io::Result<File> {
    let mut options = fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NONBLOCK | libc::O_NOFOLLOW);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
        // Windows needs this flag to open a directory for the descriptor type check.
        const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
        options.custom_flags(FILE_FLAG_OPEN_REPARSE_POINT | FILE_FLAG_BACKUP_SEMANTICS);
    }
    let file = options.open(path)?;
    if !regular(&file.metadata()?) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "not a regular file",
        ));
    }
    Ok(file)
}

pub(crate) fn create_dir(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        fs::DirBuilder::new().mode(0o700).create(path)
    }
    #[cfg(windows)]
    broca_owner_only::create_dir(path)
}

/// Create a random private directory without relying on its parent's permissions.
pub(crate) fn temp_dir_in(directory: &Path) -> io::Result<TempDir> {
    loop {
        let path = directory.join(format!("spool-{}", uuid::Uuid::new_v4()));
        match create_dir(&path) {
            Ok(()) => return Ok(TempDir(path)),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error),
        }
    }
}

pub(crate) struct TempDir(PathBuf);

impl TempDir {
    pub(crate) fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

pub(crate) fn create_file(path: &Path) -> io::Result<File> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)
    }
    #[cfg(windows)]
    broca_owner_only::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
}

/// Stage a file beside its destination with private permissions at creation.
pub(crate) fn temp_file_in(directory: &Path) -> io::Result<tempfile::NamedTempFile<File>> {
    #[cfg(unix)]
    {
        tempfile::NamedTempFile::new_in(directory)
    }
    #[cfg(windows)]
    {
        tempfile::Builder::new().make_in(directory, |path| {
            broca_owner_only::OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .open(path)
        })
    }
}

#[cfg(all(test, windows))]
#[test]
fn private_staging_keeps_its_acl_after_publication() {
    use std::io::Write;

    let root = tempfile::tempdir().unwrap();
    let mut temporary = temp_file_in(root.path()).unwrap();
    broca_owner_only::validate(temporary.path()).unwrap();
    temporary.write_all(b"test contents").unwrap();
    temporary.as_file().sync_all().unwrap();
    let published = root.path().join("published");
    temporary.persist(&published).unwrap();
    broca_owner_only::validate(&published).unwrap();
    assert_eq!(std::fs::read(published).unwrap(), b"test contents");
}
