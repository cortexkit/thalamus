//! Helpers for keeping gateway-owned conversation data private.

use std::path::Path;

/// Create a directory tree with private permissions, narrowing only the leaf if it exists.
pub fn create_private_dir_all(path: impl AsRef<Path>) -> std::io::Result<()> {
    let path = path.as_ref();
    create_dirs(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if let Ok(metadata) = std::fs::symlink_metadata(path) {
            if !metadata.file_type().is_symlink() && metadata.permissions().mode() & 0o077 != 0 {
                if let Err(error) =
                    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
                {
                    tracing::warn!(path = %path.display(), %error, "could not restrict gateway data directory");
                }
            }
        }
    }
    Ok(())
}

#[cfg(unix)]
fn create_dirs(path: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::DirBuilderExt;
    let mut builder = std::fs::DirBuilder::new();
    builder.recursive(true).mode(0o700).create(path)
}

#[cfg(not(unix))]
fn create_dirs(path: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(path)
}

/// Replace a file with private permissions when creating it; permission tightening is best effort.
pub fn write_private(path: impl AsRef<Path>, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    let path = path.as_ref();
    #[cfg(unix)]
    let mut file = {
        use std::os::unix::fs::OpenOptionsExt;
        std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(path)?
    };
    #[cfg(not(unix))]
    let mut file = std::fs::File::create(path)?;
    file.write_all(bytes)
}

/// Publish a fresh owner-only inode atomically, never opening an existing destination.
/// Authentication credentials must not inherit stale permissions or follow a symlink.
pub fn replace_private(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    let temporary = path.with_extension(format!("tmp-{:016x}", rand::random::<u64>()));
    let result = (|| {
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        }
        let mut fresh = options.open(&temporary)?;
        fresh.write_all(bytes)?;
        fresh.sync_all()?;
        std::fs::rename(&temporary, path)
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&temporary);
    }
    result
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::fs::{symlink, PermissionsExt};

    fn mode(path: &Path) -> u32 {
        std::fs::metadata(path).unwrap().permissions().mode() & 0o777
    }

    #[test]
    fn creates_private_directory_and_file() {
        let root = crate::test_scratch_dir("private-fs");
        let dir = root.join("new");
        create_private_dir_all(&dir).unwrap();
        assert_eq!(mode(&dir), 0o700);
        let file = dir.join("data");
        write_private(&file, b"secret").unwrap();
        assert_eq!(mode(&file), 0o600);
    }

    #[test]
    fn narrows_only_existing_leaf() {
        let root = crate::test_scratch_dir("private-fs-leaf");
        let parent = root.join("parent");
        std::fs::create_dir_all(&parent).unwrap();
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o755)).unwrap();
        create_private_dir_all(&parent).unwrap();
        assert_eq!(mode(&parent), 0o700);
        assert_eq!(mode(&root), 0o755);
    }

    #[test]
    fn does_not_follow_symlink_leaf() {
        let root = crate::test_scratch_dir("private-fs-link");
        let target = root.join("target");
        let link = root.join("link");
        std::fs::create_dir_all(&target).unwrap();
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o755)).unwrap();
        symlink(&target, &link).unwrap();
        create_private_dir_all(&link).unwrap();
        assert_eq!(mode(&target), 0o755);
        assert!(std::fs::symlink_metadata(link)
            .unwrap()
            .file_type()
            .is_symlink());
    }
}
