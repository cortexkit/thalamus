use std::{
    fs,
    fs::File,
    io,
    path::{Path, PathBuf},
};

/// Resolve an operator-selected root, even before its directories have been created.
/// Do not use this on descendants of a private root: their links must not be followed.
pub fn resolve_root(path: &Path) -> io::Result<PathBuf> {
    let mut existing = path;
    let mut missing = Vec::new();
    loop {
        match fs::canonicalize(existing) {
            Ok(mut root) => {
                root.extend(missing.into_iter().rev());
                return Ok(root);
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                // A dangling link is not a directory waiting to be created.
                match fs::symlink_metadata(existing) {
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                    _ => return Err(error),
                }
                missing.push(existing.file_name().ok_or(error)?);
                existing = existing.parent().expect("a file name has a parent");
                if existing.as_os_str().is_empty() {
                    existing = Path::new(".");
                }
            }
            Err(error) => return Err(error),
        }
    }
}

pub fn regular(metadata: &fs::Metadata) -> bool {
    metadata.is_file() && not_reparse(metadata)
}

pub fn directory(metadata: &fs::Metadata) -> bool {
    metadata.is_dir() && not_reparse(metadata)
}

/// A cleanup path is absent, or its entire directory chain contains only real directories.
/// Check from the top down so metadata lookups do not traverse a rejected component.
pub fn directory_chain(path: &Path) -> io::Result<bool> {
    let parents: Vec<_> = path.ancestors().collect();
    for dir in parents
        .into_iter()
        .rev()
        .filter(|dir| !dir.as_os_str().is_empty())
    {
        if matches!(
            dir.components().next(),
            Some(std::path::Component::Prefix(_))
        ) && dir.components().count() == 1
        {
            continue;
        }
        match fs::symlink_metadata(dir) {
            Ok(metadata) if directory(&metadata) => (),
            Ok(_) => {
                return Err(io::Error::other(format!(
                    "{} is not a real directory",
                    dir.display()
                )))
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(error) => {
                return Err(io::Error::new(
                    error.kind(),
                    format!("{}: {error}", dir.display()),
                ))
            }
        }
    }
    Ok(true)
}

/// A private file is absent, or it is a regular file reached through real directories.
pub fn regular_file_at(path: &Path) -> io::Result<bool> {
    let parent = path
        .parent()
        .ok_or_else(|| io::Error::other("cleanup file has no parent"))?;
    if !directory_chain(parent)? {
        return Ok(false);
    }
    match fs::symlink_metadata(path) {
        Ok(metadata) if regular(&metadata) => Ok(true),
        Ok(_) => Err(io::Error::other(format!(
            "{} is not a regular file",
            path.display()
        ))),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

/// Unlink a private file only through real directories; leave links in place.
pub fn remove_regular(path: &Path) -> io::Result<bool> {
    if !regular_file_at(path)? {
        return Ok(false);
    }
    match fs::remove_file(path) {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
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
pub fn open_regular(path: &Path) -> io::Result<File> {
    open_checked(path, fs::OpenOptions::new().read(true))
}

/// Flush a private file that another writer, such as SQLite, has already closed.
/// Windows refuses to flush a file that was opened only for reading.
pub fn sync_regular(path: &Path) -> io::Result<()> {
    open_checked(path, fs::OpenOptions::new().read(true).write(cfg!(windows)))?.sync_all()
}

fn open_checked(path: &Path, options: &mut fs::OpenOptions) -> io::Result<File> {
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

pub fn create_dir(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        fs::DirBuilder::new().mode(0o700).create(path)
    }
    #[cfg(windows)]
    broca_owner_only::create_dir(path)
}

/// Create a random private directory without relying on its parent's permissions.
pub fn temp_dir_in(directory: &Path, warn: fn(&Path, &io::Error)) -> io::Result<TempDir> {
    if !directory_chain(directory)? {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!("{} is missing", directory.display()),
        ));
    }
    loop {
        let path = directory.join(format!("spool-{}", uuid::Uuid::new_v4()));
        match create_dir(&path) {
            Ok(()) => return Ok(TempDir { path, warn }),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error),
        }
    }
}

pub struct TempDir {
    path: PathBuf,
    warn: fn(&Path, &io::Error),
}

impl TempDir {
    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let result = directory_chain(&self.path).and_then(|present| {
            if present {
                fs::remove_dir_all(&self.path)
            } else {
                Ok(())
            }
        });
        if let Err(error) = result {
            (self.warn)(&self.path, &error);
        }
    }
}

pub fn create_file(path: &Path) -> io::Result<File> {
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
pub fn temp_file_in(directory: &Path) -> io::Result<tempfile::NamedTempFile<File>> {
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

#[cfg(all(test, unix))]
#[test]
fn dropping_a_private_spool_directory_leaves_a_redirected_tree_alone() {
    let temp = tempfile::tempdir_in(std::env::temp_dir().canonicalize().unwrap()).unwrap();
    let parent = temp.path().join("staging");
    let outside = temp.path().join("outside");
    fs::create_dir(&parent).unwrap();
    fs::create_dir(&outside).unwrap();
    let spool = temp_dir_in(&parent, |_, _| {}).unwrap();
    let foreign = outside.join(spool.path().file_name().unwrap());
    fs::create_dir(&foreign).unwrap();
    let sentinel = foreign.join("keep");
    fs::write(&sentinel, b"unrelated data").unwrap();
    fs::rename(&parent, temp.path().join("original")).unwrap();
    std::os::unix::fs::symlink(&outside, &parent).unwrap();

    drop(spool);
    assert_eq!(
        fs::read(&sentinel).expect("foreign tree was removed"),
        b"unrelated data"
    );
}

#[cfg(test)]
#[test]
fn a_closed_private_file_can_be_flushed_and_a_directory_is_refused() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("closed");
    fs::write(&path, b"test contents").unwrap();
    sync_regular(&path).unwrap();
    assert_eq!(fs::read(&path).unwrap(), b"test contents");
    assert!(sync_regular(root.path()).is_err());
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
