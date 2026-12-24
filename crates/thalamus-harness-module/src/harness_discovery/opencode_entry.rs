//! The program behind an entry called `opencode` or `opencode2`. Package managers put a
//! link, a script or a small launcher there. The program itself is what gets copied and
//! started, so it's looked up from the files, and no script is ever run.

use std::{
    collections::BTreeMap,
    fs,
    io::Read,
    path::{Path, PathBuf},
};

use serde::Deserialize;

/// The npm packages of OpenCode 2 and 1. The older one is found too, so that the person can
/// be told that it's too old.
const PACKAGES: [&str; 2] = ["@opencode/cli", "opencode-ai"];

/// A launcher script is a few hundred bytes long.
const SCRIPT_LIMIT: u64 = 64 * 1024;

/// The program that `entry` starts. `None` when it can't be told from the files.
pub(super) fn program(entry: &Path) -> Option<PathBuf> {
    // Scoop and Bun put a launcher of their own there, which finds the program by a file
    // beside it and would find nothing from another folder.
    let scoop = entry.with_extension("shim");
    if scoop.is_file() {
        return Some(scoop_target(&scoop)?).filter(|program| is_native(program));
    }
    if entry.with_extension("bunx").is_file() {
        let modules = entry
            .parent()?
            .parent()?
            .join("install/global/node_modules");
        return PACKAGES
            .iter()
            .find_map(|package| packaged(&modules.join(package)));
    }
    let real = plain(entry.canonicalize().ok()?);
    if is_native(&real) {
        // A version manager's link leads to the manager, which starts OpenCode only from
        // that link.
        return is_named_opencode(&real).then(|| entry.to_owned());
    }
    // Without its install script, the npm package has a text in the program's place.
    if let Some(program) = real.parent().and_then(Path::parent).and_then(packaged) {
        return Some(program);
    }
    let target = script_target(&real)?;
    if is_native(&target) {
        return Some(target);
    }
    packaged(target.parent()?.parent()?)
}

fn is_named_opencode(program: &Path) -> bool {
    program.file_name().is_some_and(|name| {
        name.to_string_lossy()
            .to_ascii_lowercase()
            .starts_with("opencode")
    })
}

/// The start of an ELF, Mach-O or Windows program.
fn is_native(path: &Path) -> bool {
    let mut start = [0; 4];
    let read = fs::File::open(path).and_then(|mut file| file.read_exact(&mut start));
    if read.is_err() {
        return false;
    }
    matches!(
        start,
        [0x7f, b'E', b'L', b'F']
            | [0xcf, 0xfa, 0xed, 0xfe]
            | [0xca, 0xfe, 0xba, 0xbe]
            | [b'M', b'Z', ..]
    ) || is_stand_in(path)
}

/// Tests can't build a program for each system, so theirs is a script with this second line.
#[cfg(test)]
pub(crate) const STAND_IN: &str = "# stands in for a native program";

#[cfg(test)]
fn is_stand_in(path: &Path) -> bool {
    fs::read_to_string(path).is_ok_and(|text| text.lines().nth(1) == Some(STAND_IN))
}

#[cfg(not(test))]
fn is_stand_in(_: &Path) -> bool {
    false
}

/// Scoop writes `path = "C:\...\opencode.exe"`.
fn scoop_target(shim: &Path) -> Option<PathBuf> {
    let text = small_text(shim)?;
    let path = text.lines().find_map(|line| {
        let (key, value) = line.split_once('=')?;
        (key.trim() == "path").then(|| value.trim().trim_matches('"').to_owned())
    })?;
    Some(PathBuf::from(path)).filter(|path| path.is_absolute())
}

/// The file in OpenCode's npm package that a script written by npm, pnpm or yarn starts. The
/// script names it relative to its own folder.
fn script_target(script: &Path) -> Option<PathBuf> {
    let text = small_text(script)?;
    let folder = script.parent()?;
    text.split('"').find_map(|part| {
        let relative = ["$basedir", "%~dp0", "%dp0%"]
            .iter()
            .find_map(|folder| part.strip_prefix(folder))?;
        let mut names: Vec<_> = relative
            .split(['/', '\\'])
            .filter(|name| !name.is_empty())
            .collect();
        let inside = names.join("/");
        PACKAGES
            .iter()
            .any(|package| inside.contains(&format!("node_modules/{package}/bin/")))
            .then(|| {
                names
                    .drain(..)
                    .fold(folder.to_owned(), |path, name| path.join(name))
            })
    })
}

fn small_text(path: &Path) -> Option<String> {
    let mut text = String::new();
    let read = fs::File::open(path)
        .ok()?
        .take(SCRIPT_LIMIT + 1)
        .read_to_string(&mut text)
        .ok()?;
    (read as u64 <= SCRIPT_LIMIT).then_some(text)
}

#[derive(Deserialize)]
struct Manifest {
    name: String,
    version: String,
    #[serde(default, rename = "optionalDependencies")]
    optional: BTreeMap<String, String>,
}

impl Manifest {
    fn read(package: &Path) -> Option<Self> {
        serde_json::from_slice(&fs::read(package.join("package.json")).ok()?).ok()
    }
}

/// The program of the npm package in folder `package`: its own, or the one of the platform
/// package that npm installed inside or beside it.
fn packaged(package: &Path) -> Option<PathBuf> {
    let manifest = Manifest::read(package)?;
    if !PACKAGES.contains(&manifest.name.as_str()) {
        return None;
    }
    let own = package.join("bin").join("opencode.exe");
    if is_native(&own) {
        return Some(own);
    }
    // A link in a package manager's store leads away from where its neighbours are.
    let real = plain(package.canonicalize().ok()?);
    Machine::this()
        .packages(manifest.optional.keys())
        .into_iter()
        .find_map(|name| {
            real.ancestors().find_map(|folder| {
                let found = folder.join("node_modules").join(name);
                // A package manager can keep the platform package of an older release.
                if Manifest::read(&found)?.version != manifest.optional[name] {
                    return None;
                }
                ["opencode", "opencode.exe"]
                    .map(|file| found.join("bin").join(file))
                    .into_iter()
                    .find(|program| is_native(program))
            })
        })
}

/// What decides which platform package runs here.
#[derive(Clone, Copy)]
struct Machine {
    system: &'static str,
    arch: &'static str,
    avx2: bool,
    musl: bool,
}

impl Machine {
    fn this() -> Self {
        #[cfg(target_arch = "x86_64")]
        let avx2 = std::arch::is_x86_feature_detected!("avx2");
        #[cfg(not(target_arch = "x86_64"))]
        let avx2 = false;
        Self {
            system: match std::env::consts::OS {
                "macos" => "darwin",
                other => other,
            },
            arch: match std::env::consts::ARCH {
                "x86_64" => "x64",
                "aarch64" => "arm64",
                other => other,
            },
            avx2,
            musl: Path::new("/etc/alpine-release").exists(),
        }
    }

    /// The packages among `names` that can run here, the best first, in the order in which
    /// OpenCode's own install script tries them.
    fn packages<'a>(self, names: impl Iterator<Item = &'a String> + Clone) -> Vec<&'a String> {
        let Self { system, arch, .. } = self;
        let mut wanted = Vec::new();
        let baseline = [!self.avx2, self.avx2];
        let musl = if system == "linux" {
            [self.musl, !self.musl].to_vec()
        } else {
            vec![false]
        };
        for musl in musl {
            for baseline in baseline {
                let baseline = if baseline { "-baseline" } else { "" };
                let musl = if musl { "-musl" } else { "" };
                wanted.push(format!("-{system}-{arch}{baseline}{musl}"));
            }
        }
        if system == "windows" && arch == "arm64" {
            // Windows runs these under emulation.
            wanted.extend(["-windows-x64-baseline".into(), "-windows-x64".into()]);
        }
        wanted
            .iter()
            .filter_map(|end| names.clone().find(|name| name.ends_with(end.as_str())))
            .collect()
    }
}

/// `path` without the prefix that Windows puts before a resolved path.
fn plain(path: PathBuf) -> PathBuf {
    match path.to_str().and_then(|path| path.strip_prefix(r"\\?\")) {
        Some(rest) if rest.as_bytes().get(1) == Some(&b':') => PathBuf::from(rest),
        _ => path,
    }
}

#[cfg(all(test, unix))]
mod tests;
