//! Put a finished folder under its final name without replacing anything that is there.

use std::{io, path::Path};

/// Rename the folder `from` to `to` only if nothing is at `to` yet; otherwise the error's
/// kind is [`io::ErrorKind::AlreadyExists`].
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub(crate) fn publish_new(from: &Path, to: &Path) -> io::Result<()> {
    use rustix::fs::{renameat_with, RenameFlags, CWD};
    publish_by(from, to, |from, to| {
        renameat_with(CWD, from, CWD, to, RenameFlags::NOREPLACE)
    })
}

/// NFS and eCryptfs, among others, know no rename that refuses an existing target. There
/// the target is looked up first and a plain rename follows. Of what can appear between the
/// two, that rename replaces only an empty folder. Each caller either holds a lock against
/// this module's other writers or accepts the folder another one finished first.
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn publish_by(
    from: &Path,
    to: &Path,
    exclusive: impl FnOnce(&Path, &Path) -> rustix::io::Result<()>,
) -> io::Result<()> {
    use rustix::io::Errno;
    match exclusive(from, to) {
        // The last two are the same number on Linux and different ones on macOS.
        Err(error) if [Errno::INVAL, Errno::NOTSUP, Errno::OPNOTSUPP].contains(&error) => (),
        done => return done.map_err(Into::into),
    }
    match std::fs::symlink_metadata(to) {
        Ok(_) => return Err(io::ErrorKind::AlreadyExists.into()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => (),
        Err(error) => return Err(error),
    }
    std::fs::rename(from, to).map_err(|error| match error.kind() {
        io::ErrorKind::DirectoryNotEmpty => io::ErrorKind::AlreadyExists.into(),
        _ => error,
    })
}

#[cfg(windows)]
pub(crate) fn publish_new(from: &Path, to: &Path) -> io::Result<()> {
    if thalamus_harness::files::move_new(from, to)? {
        Ok(())
    } else {
        Err(io::ErrorKind::AlreadyExists.into())
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
pub(crate) fn publish_new(_from: &Path, _to: &Path) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "exclusive directory rename is unavailable",
    ))
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
mod tests {
    use super::*;
    use rustix::io::Errno;
    use std::fs;

    #[test]
    fn a_folder_is_published_where_the_file_system_has_no_exclusive_rename() {
        for refusal in [Errno::INVAL, Errno::NOTSUP, Errno::OPNOTSUPP] {
            let temp = tempfile::tempdir().unwrap();
            let (from, to) = (temp.path().join("stage"), temp.path().join("final"));
            fs::create_dir(&from).unwrap();
            fs::write(from.join("file"), "new").unwrap();
            // Even an empty folder, which a plain rename would replace, is left alone.
            fs::create_dir(&to).unwrap();
            let refused = publish_by(&from, &to, |_, _| Err(refusal)).unwrap_err();
            assert_eq!(refused.kind(), io::ErrorKind::AlreadyExists);
            assert_eq!(fs::read_dir(&to).unwrap().count(), 0);
            fs::remove_dir(&to).unwrap();

            publish_by(&from, &to, |_, _| Err(refusal)).unwrap();
            assert_eq!(fs::read_to_string(to.join("file")).unwrap(), "new");
            assert!(!from.exists());
        }
    }

    #[test]
    fn another_failure_of_the_exclusive_rename_is_not_retried() {
        let temp = tempfile::tempdir().unwrap();
        let (from, to) = (temp.path().join("stage"), temp.path().join("final"));
        fs::create_dir(&from).unwrap();
        let refused = publish_by(&from, &to, |_, _| Err(Errno::ACCESS)).unwrap_err();
        assert_eq!(refused.kind(), io::ErrorKind::PermissionDenied);
        assert!(from.exists() && !to.exists());
    }

    #[test]
    fn an_existing_target_is_never_replaced() {
        let temp = tempfile::tempdir().unwrap();
        let (from, to) = (temp.path().join("stage"), temp.path().join("final"));
        fs::create_dir(&from).unwrap();
        fs::create_dir(&to).unwrap();
        let refused = publish_new(&from, &to).unwrap_err();
        assert_eq!(refused.kind(), io::ErrorKind::AlreadyExists);
        fs::remove_dir(&to).unwrap();
        publish_new(&from, &to).unwrap();
        assert!(to.is_dir() && !from.exists());
    }
}
