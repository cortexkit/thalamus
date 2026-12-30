use cortexkit_store::{Migration, SqliteStore};
use rusqlite::{params, OptionalExtension};
use std::{
    fs, io,
    path::{Path, PathBuf},
};

const CHAIN: &str = "thalamus-personal-apps";
const MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("profiles.sql"),
}];
const HISTORY_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("history.sql"),
}];

pub(super) fn migrate(store: &SqliteStore) -> Result<(), crate::Error> {
    use thalamus_high_water::restore_install::VerifyError;
    let apply = |name, steps| {
        thalamus_high_water::restore_install::apply(store, name, steps).map_err(|error| match error
        {
            VerifyError::Ahead {
                recorded, chain, ..
            } => format!(
                "personal app storage is at version {recorded}; this build knows up to {chain}"
            )
            .into(),
            VerifyError::Other(message) => message.into(),
        })
    };
    apply(CHAIN, MIGRATIONS)?;
    apply("thalamus-personal-history", HISTORY_MIGRATIONS)
}

#[derive(Clone, Copy, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub(super) enum App {
    Opencode2,
    Pi,
}

impl App {
    pub(super) fn harness(self) -> &'static str {
        match self {
            Self::Opencode2 => "opencode2",
            Self::Pi => "pi",
        }
    }

    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Opencode2 => "OpenCode",
            Self::Pi => "Pi",
        }
    }

    pub(super) fn default_store(self, config_dir: &Path) -> Option<PathBuf> {
        match self {
            Self::Opencode2 => {
                let data = std::env::var_os("XDG_DATA_HOME")
                    .filter(|value| !value.is_empty())
                    .map(PathBuf::from)
                    .or_else(|| std::env::home_dir().map(|home| home.join(".local/share")))?;
                Some(data.join("opencode/opencode.db"))
            }
            Self::Pi => Some(config_dir.join("sessions")),
        }
    }
}

#[derive(Clone)]
pub(super) struct Profile {
    pub(super) app: App,
    pub(super) profile_id: String,
    pub(super) store_id: String,
    pub(super) store_path: PathBuf,
    /// OpenCode puts blobs here even when its database is moved elsewhere.
    pub(super) data_path: Option<PathBuf>,
    pub(super) created: bool,
}

impl Profile {
    pub(super) fn by_id(
        db: &SqliteStore,
        id: &str,
    ) -> Result<Option<(Self, PathBuf)>, crate::Error> {
        Ok(db.with_conn_fenced(|tx| {
            tx.query_row(
                "SELECT s.harness, s.id, s.path, p.config_dir FROM personal_app_profile p \
                 JOIN personal_app_store s ON s.id=p.store_id WHERE p.id=?1",
                [id],
                |row| {
                    let app = match row.get::<_, String>(0)?.as_str() {
                        "opencode2" => App::Opencode2,
                        "pi" => App::Pi,
                        _ => return Err(rusqlite::Error::InvalidQuery),
                    };
                    Ok((
                        Self {
                            app,
                            store_id: row.get(1)?,
                            store_path: PathBuf::from(row.get::<_, String>(2)?),
                            profile_id: id.into(),
                            created: false,
                            data_path: None,
                        },
                        PathBuf::from(row.get::<_, String>(3)?),
                    ))
                },
            )
            .optional()
        })?)
    }

    pub(super) fn ensure(
        db: &SqliteStore,
        root: &Path,
        app: App,
        config: &Path,
        path: &Path,
        allow_missing: bool,
    ) -> Result<Self, crate::Error> {
        let store_path = app_store(root, app, path, allow_missing)?;
        let config = canonical(config)?;
        let config = utf8(&config)?;
        let key = utf8(&store_path)?;
        let (store_id, profile_id, created) = db.with_conn_fenced(|tx| {
            tx.execute(
                "INSERT INTO personal_app_store(id, harness, path) VALUES(?1, ?2, ?3) \
                 ON CONFLICT(harness, path) DO NOTHING",
                params![
                    uuid::Uuid::new_v4().simple().to_string(),
                    app.harness(),
                    key
                ],
            )?;
            let store_id: String = tx.query_row(
                "SELECT id FROM personal_app_store WHERE harness=?1 AND path=?2",
                params![app.harness(), key],
                |row| row.get(0),
            )?;
            let created = tx.execute(
                "INSERT INTO personal_app_profile(id, store_id, config_dir) VALUES(?1, ?2, ?3) \
                 ON CONFLICT(store_id, config_dir) DO NOTHING",
                params![uuid::Uuid::new_v4().simple().to_string(), store_id, config],
            )? != 0;
            let profile_id = tx.query_row(
                "SELECT id FROM personal_app_profile WHERE store_id=?1 AND config_dir=?2",
                params![store_id, config],
                |row| row.get(0),
            )?;
            Ok((store_id, profile_id, created))
        })?;
        Ok(Self {
            app,
            store_id,
            store_path,
            profile_id,
            created,
            data_path: None,
        })
    }
}

fn utf8(path: &Path) -> io::Result<&str> {
    path.to_str().ok_or_else(invalid_path)
}

fn invalid_path() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, "Invalid app path")
}

/// A future store or configuration directory is named by its nearest existing ancestor.
pub(super) fn canonical(path: &Path) -> io::Result<PathBuf> {
    #[cfg(windows)]
    let path = native_separators(path)?;
    #[cfg(windows)]
    let path: &Path = &path;
    if !path.is_absolute() {
        return Err(invalid_path());
    }
    let mut found = path;
    let mut tail = Vec::new();
    let mut resolved = loop {
        match found.canonicalize() {
            Ok(path) => break path,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                tail.push(found.file_name().ok_or_else(invalid_path)?);
                found = found.parent().ok_or_else(invalid_path)?;
            }
            Err(error) => return Err(error),
        }
    };
    resolved.extend(tail.into_iter().rev());
    Ok(resolved)
}

pub(super) fn app_store(
    root: &Path,
    app: App,
    path: &Path,
    allow_missing: bool,
) -> io::Result<PathBuf> {
    #[cfg(windows)]
    let path = native_separators(path)?;
    #[cfg(windows)]
    let path: &Path = &path;
    if !path.is_absolute() {
        return Err(invalid_path());
    }
    let name = path.file_name().ok_or_else(invalid_path)?;
    // Rejoin the final component so spelling the path with '/.' cannot bypass the symlink check.
    let path = path.parent().ok_or_else(invalid_path)?.join(name);
    match fs::symlink_metadata(&path) {
        Ok(metadata)
            if owned(&path, &metadata)
                && match app {
                    App::Opencode2 => crate::private_fs::regular(&metadata),
                    App::Pi => crate::private_fs::directory(&metadata),
                } => {}
        Ok(_) => return Err(invalid_path()),
        Err(error) if allow_missing && error.kind() == io::ErrorKind::NotFound => (),
        Err(error) => return Err(error),
    }
    let resolved = canonical(&path)?;
    if path.starts_with(root) || resolved.starts_with(root.canonicalize()?) {
        return Err(invalid_path());
    }
    Ok(resolved)
}

#[cfg(unix)]
pub(super) fn owned(_: &Path, metadata: &fs::Metadata) -> bool {
    use std::os::unix::fs::MetadataExt;
    metadata.uid() == rustix::process::geteuid().as_raw()
}

#[cfg(windows)]
pub(super) fn owned(path: &Path, _: &fs::Metadata) -> bool {
    thalamus_harness::process_identity::store_owned_by_current_user(path).unwrap_or(false)
}

#[cfg(windows)]
fn native_separators(path: &Path) -> io::Result<std::borrow::Cow<'_, Path>> {
    let text = utf8(path)?;
    if text.contains('/') {
        // Windows does not translate forward slashes in paths with a `\\?\` prefix.
        Ok(std::borrow::Cow::Owned(text.replace('/', "\\").into()))
    } else {
        Ok(std::borrow::Cow::Borrowed(path))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(unix)]
    use std::os::unix::fs::symlink;

    #[cfg(unix)]
    #[test]
    fn a_profile_reserved_through_a_symlink_before_first_start_matches_attach() {
        let folder = tempfile::tempdir().unwrap();
        let root = folder.path().join("module");
        let real = folder.path().join("real");
        let alias = folder.path().join("alias");
        fs::create_dir(&root).unwrap();
        fs::create_dir(&real).unwrap();
        symlink(&real, &alias).unwrap();
        let (db, _, clock) = crate::personal::store::open(&root).unwrap();
        let setup =
            Profile::ensure(&db, &root, App::Pi, &alias, &alias.join("sessions"), true).unwrap();
        assert!(setup.created);
        fs::create_dir(real.join("sessions")).unwrap();
        let attach =
            Profile::ensure(&db, &root, App::Pi, &real, &real.join("sessions"), false).unwrap();
        assert!(!attach.created);
        assert_eq!(setup.profile_id, attach.profile_id);
        assert_eq!(setup.store_id, attach.store_id);
        assert_eq!(setup.store_path, attach.store_path);
        clock.close().unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn managed_locations_and_store_symlinks_are_not_personal_stores() {
        let folder = tempfile::tempdir().unwrap();
        let root = folder.path().join("module");
        fs::create_dir(&root).unwrap();
        let private = root.join("opencode.db");
        let store = folder.path().join("own.db");
        let link = folder.path().join("alias.db");
        let tree = folder.path().join("alias");
        fs::File::create(&private).unwrap();
        fs::File::create(&store).unwrap();
        symlink(&private, &link).unwrap();
        symlink(&root, &tree).unwrap();
        for path in [private, link, tree.join("opencode.db")] {
            assert!(app_store(&root, App::Opencode2, &path, false).is_err());
        }
        assert!(app_store(&root, App::Opencode2, &store, false).is_ok());
    }

    #[cfg(windows)]
    #[test]
    fn a_personal_profile_uses_the_native_windows_spelling_of_an_existing_store() {
        use std::{os::windows::process::CommandExt, process::Command};

        let folder = tempfile::tempdir().unwrap();
        let root = folder.path().join("module");
        let config = folder.path().join("Personal App Config");
        fs::create_dir(&root).unwrap();
        fs::create_dir(&config).unwrap();
        let (db, _, clock) = crate::personal::store::open(&root).unwrap();
        let missing = config.join("SESSIONS");
        let reserved = Profile::ensure(&db, &root, App::Pi, &config, &missing, true).unwrap();

        let real = config.join("sessions");
        fs::create_dir(&real).unwrap();
        let attached = Profile::ensure(&db, &root, App::Pi, &config, &real, false).unwrap();
        // A reservation under a different, not-yet-existing spelling cannot predict what
        // name the app will create. Existing aliases must all use the now authoritative name.
        assert_ne!(reserved.profile_id, attached.profile_id);
        assert_ne!(reserved.store_id, attached.store_id);
        let extended = config.canonicalize().unwrap();
        let forward: PathBuf = extended.to_str().unwrap().replace('\\', "/").into();
        let short = Command::new("cmd.exe")
            .args(["/d", "/c"])
            .raw_arg(format!(
                r#"for %I in ("{}") do @echo %~sI"#,
                config.display()
            ))
            .output()
            .unwrap();
        assert!(short.status.success());
        let short: PathBuf = std::str::from_utf8(&short.stdout).unwrap().trim().into();
        assert!(short.is_absolute());
        for alias in [
            config.with_file_name("PERSONAL APP CONFIG"),
            extended,
            forward,
            short,
        ] {
            let other =
                Profile::ensure(&db, &root, App::Pi, &alias, &alias.join("SESSIONS"), false)
                    .unwrap();
            assert_eq!(other.profile_id, attached.profile_id);
            assert_eq!(other.store_id, attached.store_id);
            assert_eq!(other.store_path, attached.store_path);
        }
        clock.close().unwrap();
    }

    #[cfg(windows)]
    #[test]
    fn a_windows_personal_store_cannot_be_a_junction_or_point_inside_the_module() {
        let folder = tempfile::tempdir().unwrap();
        let root = folder.path().join("module");
        let private = root.join("sessions");
        let own = folder.path().join("sessions");
        fs::create_dir_all(&private).unwrap();
        fs::create_dir(&own).unwrap();
        let alias = folder.path().join("alias");
        let linked = std::process::Command::new("cmd.exe")
            .args(["/d", "/c", "mklink", "/J"])
            .arg(&alias)
            .arg(&root)
            .output()
            .unwrap();
        assert!(
            linked.status.success(),
            "{}",
            String::from_utf8_lossy(&linked.stderr)
        );
        for path in [private, alias.join("sessions"), alias] {
            assert!(app_store(&root, App::Pi, &path, false).is_err());
        }
        assert!(app_store(&root, App::Pi, &own, false).is_ok());
    }
}
