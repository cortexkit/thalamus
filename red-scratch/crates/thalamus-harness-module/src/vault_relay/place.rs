//! Where the relay's socket lies.
//!
//! The system takes only a short path for a socket: about 103 bytes on macOS, 107 on Linux. A
//! data folder deep in a person's home can pass that. The socket then goes into a folder of
//! its own with a short path, in the system's runtime or temporary folder. That folder can lie
//! in a place every account of the computer writes to, so it is used only when nobody but this
//! user can have made it or can change it. Its name follows from the data folder's path: a
//! host that outlives the module finds the relay of the next start at the same address.

use sha2::{Digest, Sha256};
use std::io;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};
use std::os::unix::net::SocketAddr;
use std::path::{Path, PathBuf};

const FOLDER: &str = "vault-relay";
const SOCKET: &str = "relay.sock";

/// The data folder's path is too long for a socket, and no short folder can take it.
#[derive(Debug)]
pub(crate) struct TooLong(PathBuf);

impl std::fmt::Display for TooLong {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "the path of the folder {} is too long: the vault relay can't open its socket there, \
             nor in the system's runtime or temporary folder",
            self.0.display()
        )
    }
}

impl std::error::Error for TooLong {}

/// The folder the relay's socket is made in.
#[derive(Debug)]
pub(super) struct Place {
    folder: PathBuf,
    /// The folder isn't in the data folder, and goes when the relay stops.
    apart: bool,
}

impl Place {
    /// The socket's folder for the module data folder `data`, owner-only: the one in `data`
    /// when its path is short enough, else one of its own in the first folder of `parents`
    /// that can hold it safely.
    pub(super) fn open(data: &Path, parents: &[PathBuf]) -> Result<Self, crate::Error> {
        let folder = data.join(FOLDER);
        if fits(&folder) {
            private_folder(&folder)?;
            return Ok(Self {
                folder,
                apart: false,
            });
        }
        let id = format!("{:x}", Sha256::digest(data.as_os_str().as_encoded_bytes()));
        let name = format!("ck-relay-{}", &id[..16]);
        for parent in parents {
            let made = parent
                .canonicalize()
                .and_then(|parent| short_folder(&parent, &name));
            match made {
                Ok(folder) => {
                    return Ok(Self {
                        folder,
                        apart: true,
                    })
                }
                Err(error) => {
                    tracing::warn!(target: "vault_relay", parent = %parent.display(), %error,
                        "the vault relay's socket can't lie in this folder")
                }
            }
        }
        Err(TooLong(data.to_owned()).into())
    }

    pub(super) fn socket(&self) -> PathBuf {
        self.folder.join(SOCKET)
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(self.socket());
        if self.apart {
            let _ = std::fs::remove_dir(&self.folder);
        }
    }
}

/// The folders with a short path that this user may have: the one of the login session, the
/// user's temporary folder, and the one all users share.
pub(super) fn parents() -> Vec<PathBuf> {
    std::env::var_os("XDG_RUNTIME_DIR")
        .map(PathBuf::from)
        .into_iter()
        .chain([std::env::temp_dir(), "/tmp".into()])
        .filter(|path| path.is_absolute())
        .collect()
}

fn fits(folder: &Path) -> bool {
    SocketAddr::from_pathname(folder.join(SOCKET)).is_ok()
}

fn this_user() -> u32 {
    rustix::process::geteuid().as_raw()
}

fn private_folder(folder: &Path) -> io::Result<()> {
    // Each failure names what it was doing and where, for the log line that reports it.
    let at = |doing: &str, path: &Path| {
        let what = format!("{doing} {}", path.display());
        move |error: io::Error| io::Error::new(error.kind(), format!("{what}: {error}"))
    };
    match std::fs::symlink_metadata(folder) {
        Ok(metadata) if metadata.is_dir() => {}
        Ok(_) => {
            return Err(io::Error::other(format!(
                "{} isn't a folder",
                folder.display()
            )))
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            std::fs::DirBuilder::new()
                .mode(0o700)
                .create(folder)
                .map_err(at("creating", folder))?;
        }
        Err(error) => return Err(at("reading", folder)(error)),
    }
    std::fs::set_permissions(folder, std::fs::Permissions::from_mode(0o700))
        .map_err(at("making owner-only", folder))
}

/// The folder `name` in `parent`, a path without links.
fn short_folder(parent: &Path, name: &str) -> io::Result<PathBuf> {
    let folder = parent.join(name);
    if !fits(&folder) {
        return Err(io::Error::other("its path is too long as well"));
    }
    for above in parent.ancestors() {
        let metadata = std::fs::symlink_metadata(above)?;
        if !keeps_names(metadata.uid(), metadata.mode(), this_user()) {
            return Err(io::Error::other(format!(
                "another account could replace what lies in {}",
                above.display()
            )));
        }
    }
    match std::fs::DirBuilder::new().mode(0o700).create(&folder) {
        Err(error) if error.kind() != io::ErrorKind::AlreadyExists => return Err(error),
        _ => {}
    }
    let metadata = std::fs::symlink_metadata(&folder)?;
    if !metadata.is_dir() || !is_private(metadata.uid(), metadata.mode(), this_user()) {
        return Err(io::Error::other(format!(
            "{} is there already, and isn't a private folder of this user",
            folder.display()
        )));
    }
    Ok(folder)
}

/// Whether nobody but `user` and the system can rename or replace what `user` has in a folder
/// owned by `owner` with `mode`: no one else may write to it, or its sticky bit is set.
fn keeps_names(owner: u32, mode: u32, user: u32) -> bool {
    (owner == user || owner == 0) && (mode & 0o022 == 0 || mode & 0o1000 != 0)
}

fn is_private(owner: u32, mode: u32, user: u32) -> bool {
    owner == user && mode & 0o077 == 0
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    /// A folder whose path no socket fits in.
    fn deep(root: &Path) -> PathBuf {
        let data = root.join("a".repeat(60)).join("b".repeat(60));
        std::fs::create_dir_all(&data).unwrap();
        assert!(!fits(&data));
        data
    }

    fn parent() -> tempfile::TempDir {
        tempfile::Builder::new().prefix("p").tempdir().unwrap()
    }

    fn mode(path: &Path) -> u32 {
        std::fs::symlink_metadata(path).unwrap().mode() & 0o7777
    }

    #[test]
    fn a_long_data_folder_gets_a_private_folder_apart_that_goes_with_the_relay() {
        let (root, short) = (tempfile::tempdir().unwrap(), parent());
        let data = deep(root.path());
        let parents = [short.path().to_owned()];
        let place = Place::open(&data, &parents).unwrap();
        let folder = place.folder.clone();
        assert_eq!(
            folder.parent(),
            Some(&*short.path().canonicalize().unwrap())
        );
        assert_eq!(mode(&folder), 0o700);
        std::os::unix::net::UnixListener::bind(place.socket()).unwrap();
        assert!(!data.join(FOLDER).exists());
        drop(place);
        assert!(!folder.exists());
        // The next start has the same address, also after one that never cleaned up.
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&folder)
            .unwrap();
        assert_eq!(Place::open(&data, &parents).unwrap().folder, folder);
        // Another data folder has another one.
        let other = Place::open(&deep(short.path()), &parents).unwrap();
        assert_ne!(other.folder, folder);
    }

    #[test]
    fn a_folder_somebody_else_could_have_prepared_is_never_used() {
        let (root, short) = (tempfile::tempdir().unwrap(), parent());
        let data = deep(root.path());
        let parents = [short.path().to_owned()];
        let folder = Place::open(&data, &parents).unwrap().folder.clone();
        let refused = |why: &str| {
            let error = Place::open(&data, &parents).expect_err(why);
            assert!(error.downcast_ref::<TooLong>().is_some(), "{why}: {error}");
            assert!(error.to_string().contains("is too long"), "{error}");
        };

        let theirs = tempfile::tempdir().unwrap();
        symlink(theirs.path(), &folder).unwrap();
        refused("a link");
        std::fs::remove_file(&folder).unwrap();
        std::fs::write(&folder, "").unwrap();
        refused("a file");
        std::fs::remove_file(&folder).unwrap();
        std::fs::create_dir(&folder).unwrap();
        std::fs::set_permissions(&folder, std::fs::Permissions::from_mode(0o770)).unwrap();
        refused("a folder open to others");
        std::fs::remove_dir(&folder).unwrap();
        let open = std::fs::Permissions::from_mode(0o777);
        std::fs::set_permissions(short.path(), open).unwrap();
        refused("a parent in which others can replace it");
        let sticky = std::fs::Permissions::from_mode(0o1777);
        std::fs::set_permissions(short.path(), sticky).unwrap();
        Place::open(&data, &parents).unwrap();

        assert!(is_private(7, 0o40700, 7));
        assert!(!is_private(8, 0o40700, 7), "another account's folder");
        assert!(!keeps_names(8, 0o40755, 7), "a parent of another account");
        assert!(keeps_names(0, 0o41777, 7) && keeps_names(0, 0o40755, 7));
    }

    #[test]
    fn without_a_short_folder_the_error_names_the_long_one() {
        let root = tempfile::tempdir().unwrap();
        let data = deep(root.path());
        let long = deep(&data);
        for parents in [vec![], vec![long], vec![root.path().join("missing")]] {
            let error = Place::open(&data, &parents).unwrap_err().to_string();
            assert!(error.contains(&data.display().to_string()), "{error}");
        }
    }
}
