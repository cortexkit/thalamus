//! Embedded plugin trees, independent of host selection and launch.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    io::{self, Read, Write},
    path::{Component, Path, PathBuf},
    sync::OnceLock,
    time::{Duration, Instant},
};

use sha2::{Digest, Sha256};
use thalamus_harness::files;

use crate::{private_fs, publish_new::publish_new};

/// Where the trees are written, in the module's data folder.
const FOLDER: &str = "host-plugins";

struct EmbeddedFile {
    path: &'static str,
    bytes: &'static [u8],
}

include!(concat!(env!("OUT_DIR"), "/runtime_trees.rs"));

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeTree {
    OpenCode2,
    Pi,
    ClaudeCode,
}

impl RuntimeTree {
    pub const ALL: [Self; 3] = [Self::OpenCode2, Self::Pi, Self::ClaudeCode];

    fn manifest(self) -> &'static [EmbeddedFile] {
        match self {
            Self::OpenCode2 => OPENCODE2,
            Self::Pi => PI,
            Self::ClaudeCode => CLAUDE_CODE,
        }
    }

    /// The holder's plugin digest for the embedded files, without reading disk or a commit stamp.
    pub fn content_digest(self) -> &'static str {
        static DIGESTS: [OnceLock<String>; 3] = [const { OnceLock::new() }; 3];
        DIGESTS[self as usize].get_or_init(|| {
            manifest_digest(self.manifest().iter().map(|file| (file.path, file.bytes)))
        })
    }

    /// The same digest for one folder of the tree.
    pub fn digest_of(self, folder: &str) -> String {
        manifest_digest(self.manifest().iter().filter_map(|file| {
            let path = file.path.strip_prefix(folder)?.strip_prefix('/')?;
            Some((path, file.bytes))
        }))
    }

    pub(crate) fn embedded_file(self, path: &str) -> Option<&'static [u8]> {
        self.manifest()
            .iter()
            .find(|file| file.path == path)
            .map(|file| file.bytes)
    }

    /// Publish a whole private tree; only finished files become visible to the app.
    pub(crate) fn place_personal(self, stage: &Path, destination: &Path) -> io::Result<()> {
        let manifest = self.manifest();
        if verify(destination, manifest)? {
            return Ok(());
        }
        if private_fs::directory_chain(destination)? {
            return Err(at(
                destination,
                "the published plugin does not match the binary",
            ));
        }
        if private_fs::directory_chain(stage)? {
            fs::remove_dir_all(stage)?;
        }
        private_fs::create_dir(stage)?;
        complete(stage, manifest)?;
        for file in manifest {
            let path = stage.join(file.path);
            seal_personal_file(&path).map_err(|error| at(&path, error))?;
        }
        publish_new(stage, destination)?;
        files::sync_dir(destination.parent().expect("a plugin has a parent"))
    }

    /// The folder [`Self::prepare`] writes the tree to.
    pub fn folder(self, data: &Path) -> PathBuf {
        data.join(FOLDER).join(self.folder_name())
    }

    /// Return the verified tree folder, extracting or repairing the tree if needed.
    pub fn prepare(self, data: &Path) -> io::Result<PathBuf> {
        if data.as_os_str().is_empty()
            || data.components().any(|part| part == Component::ParentDir)
            || !private_fs::directory_chain(data)?
        {
            return Err(at(
                data,
                "expected an existing data directory without symlinks",
            ));
        }
        let plugins = data.join(FOLDER);
        let name = self.folder_name();
        let destination = plugins.join(&name);
        let manifest = self.manifest();
        if verify(&destination, manifest)? {
            return Ok(destination);
        }

        let partial = plugins.join(format!("{name}.partial"));
        if !private_fs::directory_chain(&destination)? {
            preflight(&partial, manifest)?;
        }
        ensure_dir(&plugins, data)?;
        let lock = plugins.join(format!("{name}.lock"));
        let result = (|| {
            let _guard = write_lock(&lock)?;
            if verify(&destination, manifest)? {
                return Ok(());
            }
            if private_fs::directory_chain(&destination)? {
                return complete(&destination, manifest);
            }

            preflight(&partial, manifest)?;
            ensure_dir(&partial, &plugins)?;
            let staged = directory_id(&partial)?;
            complete(&partial, manifest)?;
            if directory_id(&partial)? != staged {
                return Err(at(&partial, "staging directory was replaced"));
            }
            files::retry_held(|| publish_new(&partial, &destination))
                .map_err(|error| at(&destination, error))?;
            files::sync_dir(&plugins)
        })();

        // Recheck the published path, including if another writer placed it first.
        if verify(&destination, manifest)? {
            return Ok(destination);
        }
        result?;
        Err(at(
            &destination,
            "runtime tree failed verification after extraction",
        ))
    }
}

fn seal_personal_file(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    let file = private_fs::open_regular(path)?;
    #[cfg(windows)]
    let file = {
        use std::os::windows::fs::OpenOptionsExt;
        const FILE_READ_ATTRIBUTES: u32 = 0x0080;
        const FILE_WRITE_ATTRIBUTES: u32 = 0x0100;
        const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
        // A read handle cannot set attributes on Windows. The staged tree is private;
        // open the leaf itself and check its type before changing even its attributes.
        fs::OpenOptions::new()
            .access_mode(FILE_READ_ATTRIBUTES | FILE_WRITE_ATTRIBUTES)
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
            .open(path)?
    };
    let metadata = file.metadata()?;
    #[cfg(windows)]
    if !private_fs::regular(&metadata) {
        return Err(at(path, "not a regular file"));
    }
    let mut permissions = metadata.permissions();
    permissions.set_readonly(true);
    file.set_permissions(permissions)
}

impl RuntimeTree {
    fn name(self) -> &'static str {
        match self {
            Self::OpenCode2 => "opencode2",
            Self::Pi => "pi",
            Self::ClaudeCode => "claude-code",
        }
    }

    /// The tree's folder: its name, then enough of the digest to tell two builds apart.
    /// The files are checked against the whole digest's content either way.
    fn folder_name(self) -> String {
        // The holder's digest has a label, but ':' is not a Windows filename character.
        let digest = self
            .content_digest()
            .strip_prefix("sha256:")
            .expect("SHA-256 digest");
        format!("{}-{}", self.name(), &digest[..12])
    }

    /// Delete the folders other builds wrote for this tree. Call it only while no process
    /// can still be reading one of them.
    pub fn remove_others(self, data: &Path) -> io::Result<()> {
        let plugins = data.join(FOLDER);
        if !private_fs::directory_chain(&plugins)? {
            return Ok(());
        }
        let current = self.folder_name();
        let prefix = format!("{}-", self.name());
        for entry in fs::read_dir(&plugins)? {
            let entry = entry?;
            let other = entry.file_name().to_str().is_some_and(|name| {
                let name = name.strip_suffix(".partial").unwrap_or(name);
                // Only names this module gives its folders: exactly the prefix and digest.
                name != current
                    && name.strip_prefix(&prefix).is_some_and(|digest| {
                        digest.len() == 12 && digest.bytes().all(|b| b.is_ascii_hexdigit())
                    })
            });
            if other && entry.file_type()?.is_dir() {
                fs::remove_dir_all(entry.path())?;
            }
        }
        files::sync_dir(&plugins)
    }
}

/// Best-effort extraction at module start. Recheck the chosen tree before any host uses it.
pub fn prepare_at_start(data: &Path) {
    for tree in RuntimeTree::ALL {
        if let Err(error) = tree.prepare(data) {
            tracing::warn!(?tree, %error, "could not prepare an embedded runtime tree");
        }
    }
}

fn manifest_digest<'a>(manifest: impl Iterator<Item = (&'a str, &'a [u8])>) -> String {
    // Use the holder's directory digest encoding and traversal order. Work from the
    // embedded inventory so an unrelated file on disk cannot change the holder's identity.
    let ordered: BTreeMap<PathBuf, _> = manifest
        .map(|(path, bytes)| (path.split('/').collect(), bytes))
        .collect();
    let mut hasher = Sha256::new();
    let mut seen = BTreeSet::new();
    for (path, bytes) in ordered {
        let parents: Vec<_> = path
            .ancestors()
            .skip(1)
            .filter(|dir| !dir.as_os_str().is_empty())
            .collect();
        for dir in parents.into_iter().rev() {
            if seen.insert(dir.to_owned()) {
                let name = dir.to_string_lossy();
                hasher.update(format!("d {}\n{name}", name.len()));
            }
        }
        let name = path.to_string_lossy();
        hasher.update(format!("f {}\n{name}", name.len()));
        hasher.update(format!("sha256:{:x}", Sha256::digest(bytes)));
    }
    format!("sha256:{:x}", hasher.finalize())
}

fn at(path: &Path, reason: impl std::fmt::Display) -> io::Error {
    io::Error::other(format!("{}: {reason}", path.display()))
}

fn preflight(dir: &Path, manifest: &[EmbeddedFile]) -> io::Result<bool> {
    if !private_fs::directory_chain(dir)? {
        return Ok(false);
    }
    // Check the whole manifest before anyone tries to read or complete part of it.
    for file in manifest {
        private_fs::regular_file_at(&dir.join(file.path))?;
    }
    Ok(true)
}

fn matches_file(path: &Path, bytes: &[u8]) -> io::Result<bool> {
    if !private_fs::regular_file_at(path)? {
        return Ok(false);
    }
    let file = match private_fs::open_regular(path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(at(path, error)),
    };
    let mut actual = Vec::new();
    file.take(bytes.len() as u64 + 1)
        .read_to_end(&mut actual)
        .map_err(|error| at(path, error))?;
    Ok(actual == bytes)
}

fn verify(dir: &Path, manifest: &[EmbeddedFile]) -> io::Result<bool> {
    if !preflight(dir, manifest)? {
        return Ok(false);
    }
    let before = directory_id(dir)?;
    for file in manifest {
        if !matches_file(&dir.join(file.path), file.bytes)? {
            return Ok(false);
        }
    }
    Ok(directory_id(dir)? == before)
}

pub(crate) fn ensure_dir(dir: &Path, base: &Path) -> io::Result<()> {
    if private_fs::directory_chain(dir)? {
        return Ok(());
    }
    if dir == base {
        return Err(at(dir, "the parent directory disappeared"));
    }
    let parent = dir.parent().expect("runtime directory has a parent");
    ensure_dir(parent, base)?;
    match private_fs::create_dir(dir) {
        Ok(()) => files::sync_dir(parent)?,
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => (),
        Err(error) => return Err(at(dir, error)),
    }
    if !private_fs::directory_chain(dir)? {
        return Err(at(dir, "the directory disappeared"));
    }
    Ok(())
}

fn complete(dir: &Path, manifest: &[EmbeddedFile]) -> io::Result<()> {
    if !preflight(dir, manifest)? {
        return Err(at(dir, "the runtime directory disappeared"));
    }
    for file in manifest {
        let path = dir.join(file.path);
        if !matches_file(&path, file.bytes)? {
            ensure_dir(path.parent().expect("runtime file has a parent"), dir)?;
            write_file(&path, file.bytes)?;
        }
    }
    if !verify(dir, manifest)? {
        return Err(at(dir, "runtime tree did not match the embedded files"));
    }
    Ok(())
}

fn directory_id(path: &Path) -> io::Result<(u64, u64)> {
    if !private_fs::directory_chain(path)? {
        return Err(at(path, "the directory disappeared"));
    }
    let mut options = File::options();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        const BACKUP_SEMANTICS: u32 = 0x0200_0000;
        const OPEN_REPARSE_POINT: u32 = 0x0020_0000;
        options.custom_flags(BACKUP_SEMANTICS | OPEN_REPARSE_POINT);
    }
    let dir = options.open(path).map_err(|error| at(path, error))?;
    if !private_fs::directory(&dir.metadata()?) {
        return Err(at(path, "not a real directory"));
    }
    files::volume_identity(&dir).map_err(|error| at(path, error))
}

pub(crate) fn write_file(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let parent = path.parent().expect("runtime file has a parent");
    let parent_id = directory_id(parent)?;
    private_fs::regular_file_at(path)?;
    let temp = parent.join(format!(".runtime-{}.tmp", uuid::Uuid::new_v4()));
    let mut file = private_fs::create_file(&temp).map_err(|error| at(&temp, error))?;
    let temp_id = files::volume_identity(&file).map_err(|error| at(&temp, error))?;
    let still_owned = || {
        Ok::<_, io::Error>(
            directory_id(parent)? == parent_id
                && private_fs::regular_file_at(&temp)?
                && files::volume_identity(&private_fs::open_regular(&temp)?)? == temp_id,
        )
    };
    let written = file.write_all(bytes).and_then(|()| file.sync_all());
    drop(file);
    let result = written.and_then(|()| {
        private_fs::regular_file_at(path)?;
        if !still_owned()? {
            return Err(at(&temp, "temporary runtime file was replaced"));
        }
        fs::rename(&temp, path)?;
        files::sync_dir(parent)
    });
    if let Err(error) = result {
        if matches!(still_owned(), Ok(true)) {
            if let Err(error) = fs::remove_file(&temp) {
                tracing::warn!(path = %temp.display(), %error, "could not remove a temporary runtime file");
            }
        }
        return Err(at(path, error));
    }
    Ok(())
}

pub(crate) fn write_lock(path: &Path) -> io::Result<File> {
    if !private_fs::regular_file_at(path)? {
        match private_fs::create_file(path) {
            Ok(_) => (),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => (),
            Err(error) => return Err(at(path, error)),
        }
    }
    // Sharing the fixed staging path requires serializing the final directory rename
    // with writes. Otherwise the rename could publish a second writer's temporary file.
    let lock = private_fs::open_regular(path).map_err(|error| at(path, error))?;
    lock_before(path, lock, Instant::now() + Duration::from_secs(60))
}

fn lock_before(path: &Path, lock: File, deadline: Instant) -> io::Result<File> {
    loop {
        match lock.try_lock() {
            Ok(()) => {
                if !private_fs::regular_file_at(path)?
                    || files::volume_identity(&private_fs::open_regular(path)?)?
                        != files::volume_identity(&lock)?
                {
                    return Err(at(path, "runtime tree write lock was replaced"));
                }
                return Ok(lock);
            }
            Err(fs::TryLockError::WouldBlock) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(20));
            }
            Err(fs::TryLockError::WouldBlock) => {
                return Err(at(path, "runtime tree write lock timed out"))
            }
            Err(fs::TryLockError::Error(error)) => return Err(at(path, error)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn data() -> tempfile::TempDir {
        tempfile::tempdir_in(std::env::temp_dir().canonicalize().unwrap()).unwrap()
    }

    fn paths(data: &Path, tree: RuntimeTree) -> (PathBuf, PathBuf) {
        let plugins = data.join("host-plugins");
        let digest = tree.content_digest().strip_prefix("sha256:").unwrap();
        let name = format!("{}-{}", tree.name(), &digest[..12]);
        (plugins.join(&name), plugins.join(format!("{name}.partial")))
    }

    fn inventory(dir: &Path) -> BTreeMap<String, String> {
        fn walk(root: &Path, dir: &Path, files: &mut BTreeMap<String, String>) {
            for entry in fs::read_dir(dir).unwrap() {
                let entry = entry.unwrap();
                let path = entry.path();
                let kind = entry.file_type().unwrap();
                if kind.is_dir() {
                    walk(root, &path, files);
                } else {
                    assert!(kind.is_file(), "not a regular file: {}", path.display());
                    let name = path
                        .strip_prefix(root)
                        .unwrap()
                        .to_str()
                        .unwrap()
                        .replace('\\', "/");
                    files.insert(
                        name,
                        format!("{:x}", Sha256::digest(fs::read(path).unwrap())),
                    );
                }
            }
        }
        let mut files = BTreeMap::new();
        walk(dir, dir, &mut files);
        files
    }

    #[test]
    fn extracted_runtime_trees_match_the_release_inventory_and_holder_digest() {
        let checkout = Path::new(env!("CARGO_MANIFEST_DIR"))
            .ancestors()
            .nth(2)
            .unwrap();
        // A gitless snapshot can be tested against a separate, unchanged Git source tree.
        let reference = if let Some(source) = std::env::var_os("THALAMUS_TEST_RUNTIME_TREES_SOURCE")
        {
            assert_eq!(env!("CK_THALAMUS_HARNESS_BUILD_GIT_SHA"), "");
            assert_eq!(env!("CK_THALAMUS_HARNESS_BUILD_TREE_STATE"), "no_git_dir");
            PathBuf::from(source)
        } else {
            checkout.to_owned()
        };
        if !reference.join(".git").exists() {
            eprintln!("no Git source tree for the release inventory comparison");
            return;
        }
        let expected = std::process::Command::new("python3")
            .args([
                "-B",
                "-c",
                r#"
import hashlib, json, runpy, subprocess, sys

sys.path.insert(0, 'scripts/release')  # assets.py imports a module beside it
assets = runpy.run_path('scripts/release/assets.py')
revision = sys.argv[1] or subprocess.check_output(['git', 'rev-parse', 'HEAD'], text=True).strip()
print(json.dumps({
    path: hashlib.sha256(assets['git_bytes']('show', revision + ':' + path)).hexdigest()
    for path in assets['host_files'](revision)
}))
"#,
            ])
            .arg(env!("CK_THALAMUS_HARNESS_BUILD_GIT_SHA"))
            .current_dir(reference)
            .output()
            .unwrap();
        assert!(
            expected.status.success(),
            "{}",
            String::from_utf8_lossy(&expected.stderr)
        );
        let mut expected: BTreeMap<String, String> =
            serde_json::from_slice(&expected.stdout).unwrap();
        let data = data();
        let mut digests = BTreeSet::new();
        for (tree, prefix, required) in [
            (
                RuntimeTree::OpenCode2,
                "opencode2-plugin/thalamus/",
                &[
                    "index.ts",
                    "loader/index.ts",
                    "loader/package.json",
                    "vendor/compaction-view/index.mjs",
                    "vendor/compaction-view/compaction_view.wasm",
                ][..],
            ),
            (
                RuntimeTree::Pi,
                "pi-extension/thalamus/",
                &[
                    "index.ts",
                    "catalog.ts",
                    "loader/index.ts",
                    "vendor/compaction-view/index.mjs",
                    "vendor/compaction-view/compaction_view.wasm",
                ][..],
            ),
            (
                RuntimeTree::ClaudeCode,
                "claude-code-plugin/thalamus/",
                &[
                    ".claude-plugin/plugin.json",
                    "hooks/hooks.json",
                    "hooks/thalamus.mjs",
                ][..],
            ),
        ] {
            let prepared = tree.prepare(data.path()).unwrap();
            assert_eq!(prepared, paths(data.path(), tree).0);
            let actual = inventory(&prepared);
            for path in required {
                assert!(actual.contains_key(*path), "missing {prefix}{path}");
            }
            let mut matching = BTreeMap::new();
            expected.retain(|name, digest| {
                if let Some(name) = name.strip_prefix(prefix) {
                    matching.insert(name.to_owned(), digest.clone());
                    false
                } else {
                    true
                }
            });
            assert_eq!(actual, matching, "{prefix}");
            assert_eq!(
                tree.content_digest(),
                crate::holder_launch::digest::content_digest(&prepared).unwrap()
            );
            assert!(digests.insert(tree.content_digest()));
        }
        assert!(
            expected.is_empty(),
            "unexpected release files: {expected:?}"
        );
    }

    #[test]
    fn start_resumes_the_partial_tree_and_the_next_start_writes_nothing() {
        let data = data();
        let tree = RuntimeTree::Pi;
        let (destination, partial) = paths(data.path(), tree);
        fs::create_dir_all(&partial).unwrap();
        let first = tree
            .manifest()
            .iter()
            .find(|file| file.path == "catalog.ts")
            .unwrap();
        let already_written = partial.join(first.path);
        fs::write(&already_written, first.bytes).unwrap();
        let file_id = |path: &Path| files::volume_identity(&File::open(path).unwrap()).unwrap();
        let partial_id = directory_id(&partial).unwrap();
        let written_id = file_id(&already_written);
        let hosts = data.path().join("hosts");
        fs::create_dir(&hosts).unwrap();
        fs::write(hosts.join("keep"), b"launch record").unwrap();

        prepare_at_start(data.path());
        assert!(!partial.exists());
        assert_eq!(directory_id(&destination).unwrap(), partial_id);
        assert_eq!(file_id(&destination.join(first.path)), written_id);
        let snapshot = || {
            RuntimeTree::ALL.map(|tree| {
                let (dir, _) = paths(data.path(), tree);
                let tree_inventory = inventory(&dir);
                let stamps: Vec<_> = tree_inventory
                    .keys()
                    .map(|name| {
                        let path = dir.join(name);
                        (
                            file_id(&path),
                            fs::metadata(path).unwrap().modified().unwrap(),
                        )
                    })
                    .collect();
                (
                    directory_id(&dir).unwrap(),
                    fs::metadata(&dir).unwrap().modified().unwrap(),
                    tree_inventory,
                    stamps,
                )
            })
        };
        let before = snapshot();
        let plugins = destination.parent().unwrap();
        let before_plugins = fs::metadata(plugins).unwrap().modified().unwrap();
        prepare_at_start(data.path());
        assert_eq!(snapshot(), before);
        assert_eq!(
            fs::metadata(plugins).unwrap().modified().unwrap(),
            before_plugins
        );
        assert_eq!(fs::read(hosts.join("keep")).unwrap(), b"launch record");
    }

    #[test]
    fn host_use_repairs_missing_and_wrong_files_without_replacing_the_tree() {
        let data = data();
        let tree = RuntimeTree::Pi;
        let dest = tree.prepare(data.path()).unwrap();
        let id = directory_id(&dest).unwrap();
        let digest = tree.content_digest();
        let original = inventory(&dest);
        let extra = dest.join(".DS_Store");
        fs::write(&extra, b"unrelated").unwrap();
        let wasm = dest.join("vendor/compaction-view/compaction_view.wasm");
        let mut different = fs::read(&wasm).unwrap();
        different[0] ^= 1;
        fs::write(wasm, different).unwrap();
        fs::remove_file(dest.join("catalog.ts")).unwrap();

        assert_eq!(tree.prepare(data.path()).unwrap(), dest);
        assert_eq!(directory_id(&dest).unwrap(), id);
        assert_eq!(tree.content_digest(), digest);
        assert_eq!(fs::read(&extra).unwrap(), b"unrelated");
        let mut repaired = inventory(&dest);
        repaired.remove(".DS_Store").unwrap();
        assert_eq!(repaired, original);
    }

    #[cfg(unix)]
    #[test]
    fn unsafe_runtime_paths_are_refused_before_any_file_is_written() {
        use std::os::unix::fs::symlink;

        for component in ["plugins", "tree", "partial", "vendor", "wasm", "lock"] {
            let data = data();
            let outside = tempfile::tempdir().unwrap();
            let sentinel = outside.path().join("keep");
            fs::write(&sentinel, b"foreign").unwrap();
            let tree = RuntimeTree::OpenCode2;
            let (dest, partial) = paths(data.path(), tree);
            let plugins = dest.parent().unwrap();
            let bad = match component {
                "plugins" => plugins.to_owned(),
                "tree" => dest.clone(),
                "partial" => partial.clone(),
                "vendor" => dest.join("vendor"),
                "wasm" => dest.join("vendor/compaction-view/compaction_view.wasm"),
                "lock" => dest.with_extension("lock"),
                _ => unreachable!(),
            };
            fs::create_dir_all(bad.parent().unwrap()).unwrap();
            let target = if matches!(component, "wasm" | "lock") {
                &sentinel
            } else {
                outside.path()
            };
            symlink(target, &bad).unwrap();
            let error = tree.prepare(data.path()).unwrap_err().to_string();
            assert!(
                error.contains(bad.to_str().unwrap()),
                "{component}: {error}"
            );
            assert_eq!(fs::read_link(&bad).unwrap(), target);
            assert_eq!(fs::read(&sentinel).unwrap(), b"foreign");
            assert_eq!(fs::read_dir(outside.path()).unwrap().count(), 1);
            assert!(!dest.join("asks.ts").exists(), "wrote through {component}");
            assert!(
                !partial.join("asks.ts").exists(),
                "staged through {component}"
            );
        }
    }

    #[test]
    fn startup_continues_when_one_runtime_tree_cannot_be_rebuilt() {
        let data = data();
        let bad = RuntimeTree::ClaudeCode;
        let (dest, _) = paths(data.path(), bad);
        let plugin = dest.join(".claude-plugin/plugin.json");
        fs::create_dir_all(&plugin).unwrap();
        prepare_at_start(data.path());
        assert!(plugin.is_dir());
        assert!(!dest.join("hooks").exists());
        assert!(bad
            .prepare(data.path())
            .unwrap_err()
            .to_string()
            .contains("plugin.json"));
        assert!(paths(data.path(), RuntimeTree::OpenCode2)
            .0
            .join("index.ts")
            .is_file());
        assert!(paths(data.path(), RuntimeTree::Pi)
            .0
            .join("catalog.ts")
            .is_file());
    }

    #[test]
    fn concurrent_extractions_publish_only_the_completed_tree() {
        let data = data();
        let gate = std::sync::Barrier::new(4);
        let tree = RuntimeTree::OpenCode2;
        let (destination, partial) = paths(data.path(), tree);
        std::thread::scope(|scope| {
            let attempts: Vec<_> = (0..4)
                .map(|_| {
                    scope.spawn(|| {
                        gate.wait();
                        tree.prepare(data.path()).unwrap()
                    })
                })
                .collect();
            for attempt in attempts {
                assert_eq!(attempt.join().unwrap(), destination);
            }
        });
        assert!(!partial.exists());
        let actual = inventory(&destination);
        assert!(actual
            .keys()
            .map(String::as_str)
            .eq(tree.manifest().iter().map(|file| file.path)));
    }

    #[test]
    fn a_held_runtime_write_lock_times_out_and_is_not_removed() {
        let data = data();
        let path = data.path().join("held.lock");
        let held = write_lock(&path).unwrap();
        let second = private_fs::open_regular(&path).unwrap();
        let error = lock_before(&path, second, Instant::now()).unwrap_err();
        assert!(error
            .to_string()
            .contains("held.lock: runtime tree write lock timed out"));
        drop(held);
        assert!(path.is_file());
        assert!(write_lock(&path).is_ok());
    }

    /// Two chats that start at once both get the tree: the second waits for the first.
    #[test]
    fn a_runtime_write_waits_for_the_one_before_it() {
        let data = data();
        let path = data.path().join("shared.lock");
        let held = write_lock(&path).unwrap();
        let (tell, told) = std::sync::mpsc::channel();
        let second = {
            let path = path.clone();
            std::thread::spawn(move || {
                let lock = private_fs::open_regular(&path).unwrap();
                assert!(matches!(lock.try_lock(), Err(fs::TryLockError::WouldBlock)));
                tell.send(()).unwrap();
                lock_before(&path, lock, Instant::now() + Duration::from_secs(10)).map(drop)
            })
        };
        told.recv().unwrap();
        // Several of the waiter's 20 ms retries find the lock still held.
        std::thread::sleep(Duration::from_millis(100));
        drop(held);
        second.join().unwrap().unwrap();
    }
}
