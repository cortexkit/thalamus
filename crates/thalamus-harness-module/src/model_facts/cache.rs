use super::{FactsFile, Snapshot};
use crate::{private_fs, Error};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs, io,
    io::{Read, Write},
    path::{Path, PathBuf},
    time::{Duration, SystemTime},
};

pub(crate) const MARKER: &str = "CORTEXKIT_MODEL_FACTS";
pub(crate) const MODELS_PATH: &str = "OPENCODE_MODELS_PATH";
const FACTS: &str = "model-facts";
const MODELS: &str = "models-dev";
const RETAIN: Duration = Duration::from_secs(7 * 24 * 60 * 60);

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Paths {
    pub(crate) facts: PathBuf,
    pub(crate) models: Option<PathBuf>,
}

impl Paths {
    pub(crate) fn apply(&self, env: &mut BTreeMap<String, String>) {
        let Some(facts) = self.facts.to_str() else {
            return;
        };
        env.insert(MARKER.into(), facts.into());
        if let Some(models) = self.models.as_deref().and_then(Path::to_str) {
            env.insert(MODELS_PATH.into(), models.into());
        }
    }
}

pub(super) fn folder(root: &Path) -> PathBuf {
    root.join(FACTS)
}

pub(super) fn prepare(dir: &Path) -> io::Result<PathBuf> {
    match private_fs::create_dir(dir) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
        Err(error) => return Err(error),
    }
    if !private_fs::directory(&fs::symlink_metadata(dir)?) {
        return Err(io::Error::other("model facts output is not a directory"));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700))?;
    }
    fs::canonicalize(dir)
}

fn sha8(bytes: &[u8]) -> String {
    Sha256::digest(bytes)[..4]
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

fn write(
    dir: &Path,
    prefix: &str,
    version: i64,
    data: &impl serde::Serialize,
) -> Result<PathBuf, Error> {
    let mut bytes = serde_json::to_vec_pretty(data)?;
    bytes.push(b'\n');
    let path = dir.join(format!("{prefix}-{version}-{}.json", sha8(&bytes)));
    if let Ok(existing) = read(&path) {
        if existing == bytes {
            return Ok(path);
        }
        return Err(
            io::Error::new(io::ErrorKind::AlreadyExists, "model facts hash collision").into(),
        );
    }
    let mut temporary = private_fs::temp_file_in(dir)?;
    temporary.write_all(&bytes)?;
    let mut permissions = temporary.as_file().metadata()?.permissions();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        permissions.set_mode(0o444);
    }
    #[cfg(not(unix))]
    permissions.set_readonly(true);
    temporary.as_file().set_permissions(permissions)?;
    temporary.as_file().sync_all()?;
    temporary.persist_noclobber(&path)?;
    #[cfg(unix)]
    fs::File::open(dir)?.sync_all()?;
    Ok(path)
}

fn read(path: &Path) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    private_fs::open_regular(path)?.read_to_end(&mut bytes)?;
    Ok(bytes)
}

struct File {
    path: PathBuf,
    time: SystemTime,
    version: i64,
    hash: String,
}

impl File {
    fn decode<T: serde::de::DeserializeOwned>(&self) -> Option<T> {
        let bytes = read(&self.path).ok()?;
        (sha8(&bytes) == self.hash)
            .then(|| serde_json::from_slice(&bytes).ok())
            .flatten()
    }
}

fn files(dir: &Path, prefix: &str) -> Vec<File> {
    let mut files: Vec<_> = fs::read_dir(dir)
        .into_iter()
        .flatten()
        .filter_map(Result::ok)
        .filter_map(|entry| {
            let name = entry.file_name();
            let (version, hash) = name
                .to_str()?
                .strip_prefix(prefix)?
                .strip_prefix('-')?
                .strip_suffix(".json")?
                .rsplit_once('-')?;
            if hash.len() != 8
                || !hash.bytes().all(|b| b.is_ascii_hexdigit())
                || !entry.file_type().ok()?.is_file()
            {
                return None;
            }
            Some(File {
                path: entry.path(),
                time: entry.metadata().ok()?.modified().ok()?,
                version: version.parse().ok()?,
                hash: hash.into(),
            })
        })
        .collect();
    files.sort_unstable_by(|a, b| (a.version, a.time, &a.path).cmp(&(b.version, b.time, &b.path)));
    files
}

fn newest(dir: &Path) -> Option<Paths> {
    let mut facts = files(dir, FACTS);
    let models = files(dir, MODELS);
    while let Some(file) = facts.pop() {
        if file
            .decode::<FactsFile>()
            .is_some_and(|facts| facts.schema == 1 && facts.catalog_version == file.version)
        {
            let models = models.into_iter().rev().find(|model| {
                model.version == file.version
                    && model.decode::<Value>().is_some_and(|v| v.is_object())
            });
            return Some(Paths {
                facts: file.path,
                models: models.map(|model| model.path),
            });
        }
    }
    None
}

pub(crate) fn cached(root: &Path) -> Option<Paths> {
    let dir = folder(root);
    if !private_fs::directory(&fs::symlink_metadata(&dir).ok()?) {
        return None;
    }
    newest(&fs::canonicalize(dir).ok()?)
}

pub(super) fn publish(
    dir: &Path,
    snapshot: &Snapshot,
    models: Option<&Value>,
    old: Option<&Paths>,
) -> Result<Paths, Error> {
    if let Some(old) = old {
        let same_facts = read(&old.facts)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<FactsFile>(&bytes).ok())
            .is_some_and(|previous| snapshot.facts.same_facts(&previous));
        let same_models = match (models, &old.models) {
            (None, None) => true,
            (Some(models), Some(path)) => {
                read(path)
                    .ok()
                    .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
                    .as_ref()
                    == Some(models)
            }
            _ => false,
        };
        if same_facts && same_models {
            return Ok(old.clone());
        }
    }
    let version = snapshot.facts.catalog_version;
    // The facts file makes this version visible on restart, so publish its model list first.
    let models = models
        .map(|models| write(dir, MODELS, version, models))
        .transpose()?;
    let facts = write(dir, FACTS, version, &snapshot.facts)?;
    Ok(Paths { facts, models })
}

pub(super) fn prune(root: &Path, current: &Paths, now: SystemTime) -> io::Result<()> {
    let Some(dir) = current.facts.parent() else {
        return Ok(());
    };
    let _guard = super::held::lock();
    let in_use = super::held::paths_in_use(&thalamus_holder::holders_dir(root))?;
    let facts = files(dir, FACTS);
    let models = files(dir, MODELS);
    let expired = |time| now.duration_since(time).is_ok_and(|age| age >= RETAIN);
    // Age from when the next version took over, not from the old file's creation:
    // a file can have been the live version for months before this refresh.
    let Some(current_index) = facts.iter().position(|file| file.path == current.facts) else {
        return Ok(());
    };
    let published = &facts[..=current_index];
    for pair in published.windows(2) {
        if !in_use.contains(&pair[0].path) && expired(pair[1].time) {
            remove(&pair[0].path)?;
        }
    }
    for (index, model) in models.iter().enumerate() {
        if current.models.as_ref() == Some(&model.path) || in_use.contains(&model.path) {
            continue;
        }
        let next_version = published.iter().find(|file| file.version > model.version);
        let same_version = models.get(index + 1).filter(|next| {
            next.version == model.version
                && (next_version.is_some() || current.models.as_ref() == Some(&next.path))
        });
        if same_version
            .or(next_version)
            .is_some_and(|next| expired(next.time))
        {
            remove(&model.path)?;
        }
    }
    Ok(())
}

fn remove(path: &Path) -> io::Result<()> {
    #[cfg(windows)]
    {
        let mut permissions = fs::symlink_metadata(path)?.permissions();
        permissions.set_readonly(false);
        fs::set_permissions(path, permissions)?;
    }
    fs::remove_file(path)
}
