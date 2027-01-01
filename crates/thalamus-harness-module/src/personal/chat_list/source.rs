use super::{
    admission, not_in_app, profiles, scopes, source_changed, unreadable, App, Apps, Profile, Source,
};
use crate::{
    personal::{
        intake::pi::PiChat,
        live::{Live, Store},
    },
    runner::{
        import::list,
        person_store::{OpenCodeChat, OpenCodeStore},
        Refusal,
    },
};
use rusqlite::OptionalExtension;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::{self, Read, Seek, SeekFrom},
    path::{Path, PathBuf},
};
use thalamus_harness_pi::session_file::read_header;

impl Apps {
    pub(super) fn list_profile(&self, source: &Source) -> Result<Profile, Refusal> {
        let config = config_dir(source.harness).ok_or_else(admission::unsupported)?;
        let path = source
            .location
            .clone()
            .or_else(|| source.harness.default_store(&config))
            .ok_or_else(admission::unsupported)?;
        let path = profiles::app_store(&self.root, source.harness, &path, true)
            .map_err(|_| admission::unsupported())?;
        let key = path.to_str().ok_or_else(admission::unsupported)?;
        let existing = self
            .db
            .with_read(|conn| {
                conn.query_row(
                    "SELECT store.id, profile.id FROM personal_app_store store
             JOIN personal_app_profile profile ON profile.store_id=store.id
             WHERE store.harness=?1 AND store.path=?2 ORDER BY profile.id LIMIT 1",
                    [source.harness.harness(), key],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()
            })
            .map_err(|_| scopes::unavailable())?;
        if let Some((store_id, profile_id)) = existing {
            return Ok(Profile {
                app: source.harness,
                store_id,
                profile_id,
                store_path: path,
                data_path: None,
                created: false,
            });
        }
        Profile::ensure(&self.db, &self.root, source.harness, &config, &path, true)
            .map_err(|_| admission::unsupported())
    }
}

fn config_dir(app: App) -> Option<PathBuf> {
    let variable = match app {
        App::Opencode2 => "OPENCODE_CONFIG_DIR",
        App::Pi => "PI_CODING_AGENT_DIR",
    };
    std::env::var_os(variable)
        .filter(|path| !path.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            let home = std::env::home_dir()?;
            Some(match app {
                App::Opencode2 => std::env::var_os("XDG_CONFIG_HOME")
                    .filter(|p| !p.is_empty())
                    .map_or_else(|| home.join(".config"), PathBuf::from)
                    .join("opencode"),
                App::Pi => home.join(".pi/agent"),
            })
        })
}

pub(super) struct Reader {
    live: Live,
    path: PathBuf,
    native: String,
    folder: String,
    version: WriterVersion,
    opened_stamp: Stamp,
}

enum WriterVersion {
    OpenCode(String),
    Pi(Option<u64>),
}

impl Reader {
    pub(super) async fn open(profile: &Profile, native: &str) -> Result<Self, Refusal> {
        let profile = profile.clone();
        let native = native.to_owned();
        blocking(move || Self::open_blocking(&profile, native)).await
    }

    fn open_blocking(profile: &Profile, native: String) -> Result<Self, Refusal> {
        let path = profile.store_path.clone();
        if !path
            .try_exists()
            .map_err(|_| unreadable("unreadable", None))?
        {
            return Err(not_in_app());
        }
        let (path, store, folder, version, opened_stamp) = match profile.app {
            App::Opencode2 => {
                let chat = OpenCodeStore::open(&path)
                    .map_err(opencode_error)?
                    .chat(native.clone());
                let opened_stamp = Stamp::read(&path, true)?;
                let info = chat
                    .info()
                    .map_err(opencode_error)?
                    .ok_or_else(not_in_app)?;
                list::classify_opencode2(Some(&info.version))
                    .map_err(list::Unsupported::own_refusal)?;
                let folder = info
                    .directory
                    .into_os_string()
                    .into_string()
                    .map_err(|_| unreadable("unreadable", None))?;
                (
                    path,
                    Store::OpenCode(chat),
                    folder,
                    WriterVersion::OpenCode(info.version),
                    opened_stamp,
                )
            }
            App::Pi => {
                let file =
                    list::own_pi_file(&path, &native, read_header)?.ok_or_else(not_in_app)?;
                let request = admission::Open {
                    session_id: native.clone(),
                    file: Some(file),
                    parent_file: None,
                    parent: None,
                    compacts: None,
                    first: false,
                };
                let file = admission::pi_file(profile, &request)
                    .map_err(|_| admission::unsupported())?
                    .ok_or_else(not_in_app)?;
                let opened_stamp = Stamp::read(&file, false)?;
                let header = read_header(&file).ok_or_else(source_changed)?;
                let version = header["version"].as_u64();
                if version != Some(3) {
                    return Err(unreadable("unproven_version", None));
                }
                let folder = header["cwd"]
                    .as_str()
                    .ok_or_else(|| unreadable("invalid_journal", None))?
                    .to_owned();
                let store = Store::Pi(PiChat::new(&file, &native));
                (
                    file,
                    store,
                    folder,
                    WriterVersion::Pi(version),
                    opened_stamp,
                )
            }
        };
        Ok(Self {
            live: Live::new(store),
            path,
            native,
            folder,
            version,
            opened_stamp,
        })
    }

    pub(super) fn live(&self) -> &Live {
        &self.live
    }

    pub(super) fn folder(&self) -> &str {
        &self.folder
    }

    pub(super) fn path(&self) -> Option<&Path> {
        matches!(self.version, WriterVersion::Pi(_)).then_some(&self.path)
    }

    pub(super) fn opencode(&self) -> Option<(&OpenCodeChat, Option<&str>)> {
        match (&self.live.store, &self.version) {
            (Store::OpenCode(chat), WriterVersion::OpenCode(version)) => {
                Some((chat, Some(version)))
            }
            _ => None,
        }
    }

    pub(super) async fn check(&self) -> Result<(), Refusal> {
        if let WriterVersion::Pi(version) = self.version {
            let (path, id) = (self.path.clone(), self.native.clone());
            blocking(move || {
                let size = fs::metadata(&path).map_err(io_error)?.len();
                list::check_own_pi(&path, &id, version, size)
            })
            .await?;
        }
        Ok(())
    }

    pub(super) async fn version(&self) -> Result<String, Refusal> {
        let path = self.path.clone();
        let opened_stamp = self.opened_stamp.clone();
        let opencode = self.opencode().map(|(chat, _)| chat.clone());
        blocking(move || {
            let sqlite = opencode.is_some();
            if Stamp::read(&path, sqlite)? != opened_stamp {
                return Err(source_changed());
            }
            let mark = if let Some(chat) = opencode {
                let mark = chat.change_mark().map_err(opencode_error)?;
                json!(["opencode2", opened_stamp, mark.session_event()])
            } else {
                json!(["pi", opened_stamp, pi_leaf(&path)?])
            };
            if Stamp::read(&path, sqlite)? != opened_stamp {
                return Err(source_changed());
            }
            Ok(format!("{:x}", Sha256::digest(mark.to_string()))[..32].to_owned())
        })
        .await
    }
}

#[derive(Clone, PartialEq, serde::Serialize)]
struct Stamp {
    file: Value,
    wal: Option<Value>,
}

impl Stamp {
    fn read(path: &Path, sqlite: bool) -> Result<Self, Refusal> {
        let file = stamp(path).map_err(io_error)?;
        let wal = if sqlite {
            let mut wal = path.as_os_str().to_owned();
            wal.push("-wal");
            optional_stamp(Path::new(&wal)).map_err(io_error)?
        } else {
            None
        };
        Ok(Self { file, wal })
    }
}

/// Pi continues from the last entry in its append-only journal. Read its id, not its path.
fn pi_leaf(path: &Path) -> Result<Option<String>, Refusal> {
    #[derive(serde::Deserialize)]
    struct Tail {
        #[serde(rename = "type")]
        kind: String,
        id: Option<String>,
    }

    let mut file = crate::private_fs::open_regular(path).map_err(io_error)?;
    let len = file.metadata().map_err(io_error)?.len();
    let cap = thalamus_harness_pi::content::MAX_LINE_BYTES as u64 + 1;
    let mut bytes = 4096;
    let mut tail = Vec::new();
    loop {
        let start = len.saturating_sub(bytes);
        file.seek(SeekFrom::Start(start)).map_err(io_error)?;
        tail.clear();
        file.by_ref()
            .take(len - start)
            .read_to_end(&mut tail)
            .map_err(io_error)?;
        if tail.last() != Some(&b'\n') {
            return Err(source_changed());
        }
        let mut lines = tail[..tail.len() - 1]
            .rsplit(|byte| *byte == b'\n')
            .peekable();
        while let Some(line) = lines.next() {
            if start != 0 && lines.peek().is_none() {
                break;
            }
            let row = serde_json::from_slice::<Tail>(line)
                .map_err(|_| unreadable("invalid_journal", None))?;
            if row.kind == "session" {
                return Ok(None);
            }
            if row.id.is_some() {
                return Ok(row.id);
            }
        }
        if bytes == cap || start == 0 {
            return Err(unreadable("invalid_journal", None));
        }
        bytes = cap.min(bytes * 2);
    }
}

fn stamp(path: &Path) -> io::Result<Value> {
    let metadata = fs::symlink_metadata(path)?;
    if !metadata.is_file() || !profiles::owned(path, &metadata) {
        return Err(io::Error::other("not an owned file"));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Ok(json!([
            metadata.dev(),
            metadata.ino(),
            metadata.len(),
            metadata.mtime(),
            metadata.mtime_nsec(),
            metadata.ctime(),
            metadata.ctime_nsec()
        ]))
    }
    #[cfg(not(unix))]
    Ok(json!([metadata.len(), metadata.modified()?]))
}

fn optional_stamp(path: &Path) -> io::Result<Option<Value>> {
    match stamp(path) {
        Ok(stamp) => Ok(Some(stamp)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

fn io_error(error: io::Error) -> Refusal {
    if error.kind() == io::ErrorKind::NotFound {
        not_in_app()
    } else {
        unreadable("unreadable", None)
    }
}

fn opencode_error(error: crate::runner::person_store::Error) -> Refusal {
    match error.code {
        "opencode_database_missing" => not_in_app(),
        "database_read_busy" | "opencode_database_replaced" => source_changed(),
        _ => unreadable("unreadable", None),
    }
}

pub(super) fn intake_error(error: crate::Error) -> Refusal {
    if let Some(picture) = error.downcast_ref::<crate::personal::intake::UnreadablePicture>() {
        return unreadable("opencode_media_blob", Some(&picture.mid));
    }
    if let Some(error) = error.downcast_ref::<crate::runner::person_store::Error>() {
        return match error.code {
            "opencode_database_missing" => not_in_app(),
            "database_read_busy" | "opencode_database_replaced" => source_changed(),
            _ => unreadable("unreadable", None),
        };
    }
    if error.to_string() == "the chat changed while it was read" {
        source_changed()
    } else {
        unreadable("unreadable", None)
    }
}

async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> Result<T, Refusal> + Send + 'static,
) -> Result<T, Refusal> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|_| scopes::unavailable())?
}
