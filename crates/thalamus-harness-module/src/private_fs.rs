use std::{fs::File, io, path::Path};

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
