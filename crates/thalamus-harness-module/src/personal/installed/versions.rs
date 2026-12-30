use super::super::profiles::App;
use crate::{
    private_fs,
    runtime_trees::{self, RuntimeTree},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs, io,
    io::Read,
    path::{Path, PathBuf},
    time::{Duration, SystemTime},
};

const REPLACED_FOR: Duration = Duration::from_secs(30 * 24 * 60 * 60);

#[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Pin {
    format: u8,
    folder: String,
    version: String,
}

fn tree(app: App) -> RuntimeTree {
    match app {
        App::Opencode2 => RuntimeTree::OpenCode2,
        App::Pi => RuntimeTree::Pi,
    }
}

pub(super) fn root(data: &Path) -> PathBuf {
    data.join("personal/app")
}

pub(super) fn entry(data: &Path, app: App) -> PathBuf {
    root(data).join(app.harness())
}

fn version(source: &[u8]) -> io::Result<&str> {
    std::str::from_utf8(source)
        .ok()
        .and_then(|text| {
            text.lines().find_map(|line| {
                line.strip_prefix("export const VERSION = \"")?
                    .strip_suffix("\";")
            })
        })
        .ok_or_else(|| io::Error::other("the embedded personal plugin has no version"))
}

fn belongs(app: App, name: &str) -> bool {
    name.strip_prefix(app.harness())
        .and_then(|rest| rest.strip_prefix('-'))
        .is_some_and(|digest| {
            digest.len() == 64
                && digest
                    .bytes()
                    .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
        })
}

fn read(path: &Path) -> io::Result<Option<Vec<u8>>> {
    if private_fs::regular_file_at(path)? {
        let mut bytes = Vec::new();
        private_fs::open_regular(path)?
            .take(65_536)
            .read_to_end(&mut bytes)?;
        Ok(Some(bytes))
    } else {
        Ok(None)
    }
}

fn pin(dir: &Path, file: &str, app: App) -> io::Result<Option<Pin>> {
    Ok(read(&dir.join(file))?
        .and_then(|bytes| serde_json::from_slice::<Pin>(&bytes).ok())
        .filter(|pin| {
            pin.format == 1
                && pin
                    .folder
                    .strip_prefix("versions/")
                    .is_some_and(|name| belongs(app, name))
        }))
}

fn write_changed(path: &Path, bytes: &[u8]) -> io::Result<()> {
    if read(path)?.as_deref() != Some(bytes) {
        runtime_trees::write_file(path, bytes)?;
    }
    Ok(())
}

fn embedded(tree: RuntimeTree, path: &str) -> io::Result<&'static [u8]> {
    tree.embedded_file(path)
        .ok_or_else(|| io::Error::other(format!("the personal plugin has no {path}")))
}

pub(in super::super) fn place(data: &Path, app: App) -> io::Result<()> {
    let dir = entry(data, app);
    let versions = root(data).join("versions");
    runtime_trees::ensure_dir(&dir, data)?;
    runtime_trees::ensure_dir(&versions, data)?;
    let _lock = runtime_trees::write_lock(&dir.join(".install.lock"))?;

    let tree = tree(app);
    let digest = tree
        .content_digest()
        .strip_prefix("sha256:")
        .expect("SHA-256 digest");
    let name = format!("{}-{digest}", app.harness());
    let next = Pin {
        format: 1,
        folder: format!("versions/{name}"),
        version: version(embedded(tree, "own/version.ts")?)?.into(),
    };
    tree.place_personal(
        &versions.join(format!(".{}-partial", app.harness())),
        &versions.join(&name),
    )?;

    let package = match app {
        App::Opencode2 => br#"{"name":"@cortexkit/thalamus-own-opencode","type":"module","exports":{"./server":"./index.ts","./tui":"./window.ts"}}"#.as_slice(),
        App::Pi => br#"{"name":"@cortexkit/thalamus-own-pi","type":"module","pi":{"extensions":["./index.ts"]}}"#.as_slice(),
    };
    write_changed(&dir.join("package.json"), package)?;
    let shared = embedded(tree, "own-loader/choose.ts")?;
    // OpenCode's window is a process of its own and loads its part from the same folder.
    let window = (app == App::Opencode2).then_some(("own-loader/window.ts", "window.ts"));
    for (source, placed) in [Some(("own-loader/entry.ts", "index.ts")), window]
        .into_iter()
        .flatten()
    {
        // The source wrapper imports the shared chooser for type checking. In the placed
        // loader both live in one file, so a native app need not watch another source file.
        let wrapper = embedded(tree, source)?
            .strip_prefix(b"import { ownLoader } from \"./choose.ts\";\n")
            .ok_or_else(|| io::Error::other("the loader wrapper must import the chooser first"))?;
        write_changed(&dir.join(placed), &[shared, wrapper].concat())?;
    }

    let current = pin(&dir, "current.json", app)?;
    if current.as_ref() != Some(&next) {
        if let Some(old) = &current {
            if old.folder != next.folder {
                let name = old.folder.trim_start_matches("versions/");
                runtime_trees::write_file(&dir.join(format!(".replaced-{name}")), b"")?;
            }
        }
        runtime_trees::write_file(&dir.join("current.json"), &serde_json::to_vec(&next)?)?;
    }
    prune(app, &dir, &versions, &next, SystemTime::now())
}

fn attached_flag(dir: &Path, version: &str) -> PathBuf {
    // The version comes from an app, not from a trusted path component.
    dir.join(format!(".attached-{:x}", Sha256::digest(version)))
}

pub(in super::super) fn keep_attached(data: &Path, app: App, version: &str) -> io::Result<()> {
    let dir = entry(data, app);
    if private_fs::directory_chain(&dir)? {
        write_changed(&attached_flag(&dir, version), b"")?;
    }
    Ok(())
}

fn prune(app: App, dir: &Path, versions: &Path, current: &Pin, now: SystemTime) -> io::Result<()> {
    let worked = [
        pin(dir, "worked.json", app)?,
        pin(dir, "worked-window.json", app)?,
    ];
    for candidate in fs::read_dir(versions)? {
        let candidate = candidate?;
        let name = candidate.file_name();
        let Some(name) = name.to_str().filter(|name| belongs(app, name)) else {
            continue;
        };
        if !candidate.file_type()?.is_dir() {
            continue;
        }
        let relative = format!("versions/{name}");
        if current.folder == relative || worked.iter().flatten().any(|pin| pin.folder == relative) {
            continue;
        }
        let replaced = dir.join(format!(".replaced-{name}"));
        if !private_fs::regular_file_at(&replaced)? {
            // A crash before publishing current can leave a complete but unselected tree.
            // Do not guess its age or whether a loader has read it.
            continue;
        }
        if now
            .duration_since(fs::metadata(&replaced)?.modified()?)
            .unwrap_or_default()
            < REPLACED_FOR
        {
            continue;
        }
        let Some(source) = read(&candidate.path().join("own/version.ts"))? else {
            continue;
        };
        if private_fs::regular_file_at(&attached_flag(dir, version(&source)?))? {
            continue;
        }
        fs::remove_dir_all(candidate.path())?;
        private_fs::remove_regular(&replaced)?;
    }
    Ok(())
}

pub(crate) fn refresh(data: &Path) {
    for app in [App::Opencode2, App::Pi] {
        let result = private_fs::directory_chain(&entry(data, app)).and_then(|exists| {
            if exists {
                place(data, app)
            } else {
                Ok(())
            }
        });
        if let Err(error) = result {
            tracing::warn!(app = app.harness(), %error, "could not refresh the personal plugin");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn data() -> tempfile::TempDir {
        tempfile::tempdir_in(std::env::temp_dir().canonicalize().unwrap()).unwrap()
    }

    #[test]
    fn personal_profiles_publish_complete_private_trees_without_creating_an_unused_loader() {
        let data = data();
        let app = App::Pi;
        refresh(data.path());
        assert!(!root(data.path()).exists());
        place(data.path(), app).unwrap();
        let dir = entry(data.path(), app);
        let pin = pin(&dir, "current.json", app).unwrap().unwrap();
        let destination = root(data.path()).join(&pin.folder);
        assert!(destination.join("own/index.ts").is_file());
        assert!(destination.join("vendor/subc-client/consumer.js").is_file());
        assert!(!entry(data.path(), App::Opencode2).exists());
        #[cfg(windows)]
        {
            broca_owner_only::validate_inheritable_directory(&dir).unwrap();
            broca_owner_only::validate(dir.join("index.ts")).unwrap();
            assert!(fs::metadata(destination.join("own/index.ts"))
                .unwrap()
                .permissions()
                .readonly());
        }
        #[cfg(unix)]
        for (path, mode) in [
            (dir.clone(), 0o700),
            (dir.join("index.ts"), 0o600),
            (destination, 0o700),
            (
                root(data.path()).join(&pin.folder).join("own/index.ts"),
                0o400,
            ),
        ] {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(path).unwrap().permissions().mode() & 0o777,
                mode
            );
        }
    }

    #[cfg(windows)]
    #[test]
    fn a_personal_plugin_update_leaves_an_open_old_version_untouched() {
        use std::os::windows::fs::OpenOptionsExt;

        let data = data();
        let app = App::Pi;
        let dir = entry(data.path(), app);
        runtime_trees::ensure_dir(&dir, data.path()).unwrap();
        let old = Pin {
            format: 1,
            folder: format!("versions/pi-{}", "1".repeat(64)),
            version: "0.1.0".into(),
        };
        let old_source = root(data.path()).join(&old.folder).join("own/index.ts");
        runtime_trees::ensure_dir(old_source.parent().unwrap(), data.path()).unwrap();
        runtime_trees::write_file(&old_source, b"old version").unwrap();
        runtime_trees::write_file(
            &dir.join("current.json"),
            &serde_json::to_vec(&old).unwrap(),
        )
        .unwrap();
        let mut open = fs::OpenOptions::new()
            .read(true)
            .share_mode(1) // FILE_SHARE_READ: neither replacement nor writes are shared.
            .open(&old_source)
            .unwrap();

        place(data.path(), app).unwrap();

        let current = pin(&dir, "current.json", app).unwrap().unwrap();
        assert_ne!(current, old);
        assert!(root(data.path())
            .join(current.folder)
            .join("own/index.ts")
            .is_file());
        let mut contents = String::new();
        open.read_to_string(&mut contents).unwrap();
        assert_eq!(contents, "old version");
        assert_eq!(fs::read(old_source).unwrap(), b"old version");
    }

    #[test]
    fn personal_update_discards_an_interrupted_copy_before_moving_the_current_pin() {
        let data = data();
        let app = App::Opencode2;
        let root = root(data.path());
        let dir = entry(data.path(), app);
        let old = Pin {
            version: "0.1.0".into(),
            format: 1,
            folder: format!("versions/opencode2-{}", "1".repeat(64)),
        };
        let stage = root.join("versions/.opencode2-partial");
        fs::create_dir_all(&stage).unwrap();
        fs::write(stage.join("unexpected"), "an interrupted write").unwrap();
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("current.json"), serde_json::to_vec(&old).unwrap()).unwrap();
        refresh(data.path());
        let current = pin(&dir, "current.json", app).unwrap().unwrap();
        assert_ne!(current, old);
        assert!(!stage.exists());
        let installed = root.join(&current.folder);
        assert!(!installed.join("unexpected").exists());
        assert_eq!(
            fs::read(installed.join("own/index.ts")).unwrap(),
            embedded(tree(app), "own/index.ts").unwrap()
        );
        assert!(dir
            .join(format!(
                ".replaced-{}",
                old.folder.trim_start_matches("versions/")
            ))
            .is_file());
    }

    #[test]
    fn personal_cleanup_keeps_current_worked_recent_and_attached_versions() {
        let data = data();
        let app = App::Pi;
        let dir = entry(data.path(), app);
        let versions = root(data.path()).join("versions");
        fs::create_dir_all(&dir).unwrap();
        let old = SystemTime::now() - REPLACED_FOR - Duration::from_secs(60);
        let install = |key: char, replaced_at| {
            let name = format!("pi-{}", key.to_string().repeat(64));
            let version = format!("0.1.{key}");
            let folder = versions.join(&name);
            fs::create_dir_all(folder.join("own")).unwrap();
            fs::write(
                folder.join("own/version.ts"),
                format!("export const VERSION = \"{version}\";\n"),
            )
            .unwrap();
            fs::File::create(dir.join(format!(".replaced-{name}")))
                .unwrap()
                .set_modified(replaced_at)
                .unwrap();
            (
                Pin {
                    format: 1,
                    folder: format!("versions/{name}"),
                    version,
                },
                folder,
            )
        };
        let (current, current_dir) = install('1', old);
        let (worked, worked_dir) = install('2', old);
        let (_, recent_dir) = install('3', SystemTime::now());
        let (attached, attached_dir) = install('4', old);
        let (_, expired_dir) = install('5', old);
        fs::write(
            dir.join("worked.json"),
            serde_json::to_vec(&worked).unwrap(),
        )
        .unwrap();
        keep_attached(data.path(), app, &attached.version).unwrap();
        prune(app, &dir, &versions, &current, SystemTime::now()).unwrap();
        assert!(!expired_dir.exists());
        for retained in [current_dir, worked_dir, recent_dir, attached_dir] {
            assert!(retained.is_dir());
        }
    }
}
