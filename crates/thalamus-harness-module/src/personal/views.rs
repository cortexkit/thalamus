use super::{admission::valid_id, profiles::Profile};
use sha2::{Digest, Sha256};
use std::{io, path::Path};

pub(super) fn remove(root: &Path, profile: &Profile, chat: &str) -> io::Result<()> {
    if !valid_id(chat) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Invalid chat ID",
        ));
    }
    let key = store_key(profile.app.harness(), &profile.store_path)?;
    let file = format!("{chat}.json");
    match unlink_beneath(root, &["personal", "views", &key[..32]], &file) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

fn store_key(harness: &str, path: &Path) -> io::Result<String> {
    let path = path.to_str().ok_or(io::ErrorKind::InvalidInput)?;
    #[cfg(windows)]
    let path = {
        // The app's native realpath returns a drive-letter or network-share path without Rust's namespace.
        // Keep the filesystem's case, including on volumes with case-sensitive directories.
        let path = path.replace('/', "\\");
        if let Some(unc) = path.strip_prefix(r"\\?\UNC\") {
            format!(r"\\{unc}")
        } else {
            path.strip_prefix(r"\\?\").unwrap_or(&path).to_owned()
        }
    };
    Ok(format!(
        "{:x}",
        Sha256::digest(format!("{harness}\0{path}"))
    ))
}

#[cfg(all(test, windows))]
#[test]
fn personal_windows_view_key_matches_the_plugins() {
    for path in [
        r"C:\People\Alice\opencode.db",
        r"\\?\C:\People\Alice\opencode.db",
        "C:/People/Alice/opencode.db",
    ] {
        assert_eq!(
            &store_key("opencode2", Path::new(path)).unwrap()[..32],
            "fbe05917b1ae9e545aeb8e0cc05d9cb6"
        );
    }
    let key = |path| store_key("opencode2", Path::new(path)).unwrap();
    assert_eq!(
        key(r"\\?\UNC\server\share\opencode.db"),
        key(r"\\server\share\opencode.db")
    );
    assert_ne!(key(r"C:\Alice\opencode.db"), key(r"C:\ALICE\opencode.db"));
}

#[cfg(all(test, windows))]
#[test]
fn personal_windows_removes_only_the_named_view() {
    let data = tempfile::tempdir().unwrap();
    let profile = Profile {
        app: super::profiles::App::Opencode2,
        store_path: Path::new(r"\\?\C:\People\Alice\opencode.db").into(),
        data_path: None,
        store_id: "store".into(),
        profile_id: "profile".into(),
        created: false,
    };
    let views = data
        .path()
        .join("personal/views/fbe05917b1ae9e545aeb8e0cc05d9cb6");
    std::fs::create_dir_all(&views).unwrap();
    std::fs::write(views.join("chat.json"), "remove").unwrap();
    std::fs::write(views.join("keep.json"), "keep").unwrap();
    assert!(remove(data.path(), &profile, r"..\keep").is_err());
    remove(data.path(), &profile, "chat").unwrap();
    remove(data.path(), &profile, "chat").unwrap();
    assert!(!views.join("chat.json").exists());
    assert_eq!(
        std::fs::read_to_string(views.join("keep.json")).unwrap(),
        "keep"
    );
}

#[cfg(unix)]
fn unlink_beneath(root: &Path, folders: &[&str], file: &str) -> io::Result<()> {
    use rustix::fs::{open, openat, unlinkat, AtFlags, Mode, OFlags};
    let access = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC;
    let mut at = open(root, access, Mode::empty())?;
    for folder in folders {
        at = openat(&at, *folder, access | OFlags::NOFOLLOW, Mode::empty())?;
    }
    unlinkat(&at, file, AtFlags::empty())?;
    Ok(())
}

#[cfg(windows)]
fn unlink_beneath(root: &Path, folders: &[&str], file: &str) -> io::Result<()> {
    thalamus_harness::process_identity::unlink_beneath(root, folders, file)
}

#[cfg(all(test, unix))]
#[test]
fn a_hostile_chat_id_or_symlink_cannot_remove_a_file_outside_the_view_folder() {
    let data = tempfile::tempdir().unwrap();
    let external = tempfile::tempdir().unwrap();
    let store_path = external.path().join("opencode.db");
    let profile = Profile {
        app: super::profiles::App::Opencode2,
        store_path,
        data_path: None,
        store_id: "store".into(),
        profile_id: "profile".into(),
        created: false,
    };
    let real_file = external.path().join("chat.json");
    std::fs::write(&real_file, "keep").unwrap();
    let key = format!(
        "{:x}",
        Sha256::digest(format!(
            "opencode2\0{}",
            profile.store_path.to_str().unwrap()
        ))
    );
    let views = data.path().join("personal/views");
    std::fs::create_dir_all(&views).unwrap();
    let neighboring = views.join("escaping.json");
    std::fs::write(&neighboring, "keep").unwrap();
    std::fs::create_dir(views.join(&key[..32])).unwrap();
    assert!(remove(data.path(), &profile, "../escaping").is_err());
    assert_eq!(std::fs::read_to_string(&neighboring).unwrap(), "keep");
    std::fs::remove_dir(views.join(&key[..32])).unwrap();
    std::os::unix::fs::symlink(external.path(), views.join(&key[..32])).unwrap();
    for chat in ["../../chat", "../chat", "chat", "/chat", "..", "."] {
        assert!(remove(data.path(), &profile, chat).is_err(), "{chat}");
        assert_eq!(std::fs::read_to_string(&real_file).unwrap(), "keep");
    }
}
