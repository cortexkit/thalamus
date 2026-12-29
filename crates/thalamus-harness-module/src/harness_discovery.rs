//! Find the copies of the harness programs without reading config or launching hosts.

use cortexkit_role_llm_runner::errors;
use std::{
    borrow::Cow,
    collections::HashSet,
    fs,
    future::Future,
    io,
    path::{Component, Path, PathBuf},
};

use crate::{
    harness_install::{FailureCause, InstallError, SignInPlugin},
    harness_versions::{safe_version_component, Harness, Label},
    pi_program::find,
    private_fs,
};

mod program_entry;
#[cfg(all(test, unix))]
pub(crate) use program_entry::STAND_IN;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiscoverableHarness {
    ClaudeCode,
    Antigravity,
    OpenCode,
    /// Only the person's own; Thalamus installs none.
    Pi,
    /// The sign-in plugins for a person's own OpenCode. They're installed like a program but
    /// aren't one: no search finds them, and nothing starts them.
    OpenCodeSignIns,
}

impl From<DiscoverableHarness> for Harness {
    fn from(harness: DiscoverableHarness) -> Self {
        match harness {
            DiscoverableHarness::ClaudeCode => Self::ClaudeCode,
            DiscoverableHarness::Antigravity => Self::Antigravity,
            DiscoverableHarness::OpenCode | DiscoverableHarness::OpenCodeSignIns => Self::OpenCode,
            DiscoverableHarness::Pi => Self::Pi,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SearchPlatform {
    Unix,
    Windows,
}

/// Where Homebrew and Node's own installer put programs for every user of a Mac or a Linux
/// computer: Homebrew on Macs with Apple's processors, on other Macs, and on Linux.
pub const SHARED_DIRS: [&str; 3] = [
    "/opt/homebrew/bin",
    "/usr/local/bin",
    "/home/linuxbrew/.linuxbrew/bin",
];

/// Native paths supplied by the caller. Split PATH with the platform's path-list rules.
pub struct SearchPaths<'a> {
    pub platform: SearchPlatform,
    pub path_dirs: &'a [PathBuf],
    /// HOME on Unix, USERPROFILE on Windows.
    pub home: Option<&'a Path>,
    pub local_app_data: Option<&'a Path>,
    /// APPDATA on Windows, below which npm keeps a person's global programs.
    pub app_data: Option<&'a Path>,
    /// ProgramFiles on Windows, where Node's installer puts Node.
    pub program_files: Option<&'a Path>,
    /// XDG_DATA_HOME, when it is set.
    pub data_home: Option<&'a Path>,
    /// The folders for everybody's programs on this computer ([`SHARED_DIRS`]).
    pub shared_dirs: &'a [PathBuf],
    /// The folders of the PATH that the person has in their terminal, once their shell was
    /// asked. They come last, so that asking changes nothing that is found without them.
    pub login_dirs: &'a [PathBuf],
}

impl SearchPaths<'_> {
    /// Enumerate path spellings, not files: selection checks each one in order.
    pub fn candidates(&self, harness: DiscoverableHarness) -> impl Iterator<Item = PathBuf> + '_ {
        let windows = self.platform == SearchPlatform::Windows;
        let names: &[&str] = match (harness, windows) {
            (DiscoverableHarness::ClaudeCode, false) => &["claude"],
            // Claude Code's own installer puts a program there, and npm a script.
            (DiscoverableHarness::ClaudeCode, true) => &["claude.exe", "claude.cmd"],
            (DiscoverableHarness::Antigravity, false) => &["agy", "antigravity"],
            (DiscoverableHarness::Antigravity, true) => &["agy.exe", "antigravity.exe"],
            (DiscoverableHarness::OpenCodeSignIns, _) => &[],
            // Many people keep OpenCode 1 under the first name and 2 under the second.
            (DiscoverableHarness::OpenCode, false) => &["opencode", "opencode2"],
            // npm puts a script there, everything else a program.
            (DiscoverableHarness::OpenCode, true) => &[
                "opencode.exe",
                "opencode.cmd",
                "opencode2.exe",
                "opencode2.cmd",
            ],
            // Windows starts `pi.cmd`; npm's `pi` beside it is a shell script.
            (DiscoverableHarness::Pi, false) => &["pi"],
            (DiscoverableHarness::Pi, true) => &["pi.cmd", "pi.exe"],
        };
        let usual = if harness == DiscoverableHarness::OpenCode {
            self.opencode_folders()
        } else if harness == DiscoverableHarness::Pi {
            let mut folders = self.pi_folders();
            folders.retain(|folder| !self.path_dirs.contains(folder));
            folders
        } else {
            let home_bin = self
                .home
                .filter(|home| home.is_absolute())
                .map(|home| home.join(".local").join("bin"));
            let fallback = if windows {
                let programs = self
                    .local_app_data
                    .filter(|dir| dir.is_absolute())
                    .map(|dir| dir.join("Programs").join(Harness::from(harness).as_str()));
                let volta = (harness == DiscoverableHarness::ClaudeCode)
                    .then(|| self.volta("@anthropic-ai/claude-code"))
                    .flatten();
                programs.into_iter().chain(volta).collect()
            } else {
                self.shared_dirs.to_vec()
            };
            home_bin.into_iter().chain(fallback).collect()
        };

        self.path_dirs
            .iter()
            .filter(|dir| dir.is_absolute())
            .cloned()
            .chain(usual)
            .chain(self.login_dirs.iter().cloned())
            .flat_map(move |dir| names.iter().map(move |name| dir.join(name)))
    }

    /// The folders of PATH, those in which Pi's installers put it and its Node, and then those
    /// of the person's terminal, in this order and each once.
    pub(crate) fn pi_and_path_folders(&self) -> Vec<PathBuf> {
        let mut folders = Vec::new();
        let path_dirs = self.path_dirs.iter().filter(|dir| dir.is_absolute());
        let last = self.login_dirs.iter().cloned();
        for folder in path_dirs.cloned().chain(self.pi_folders()).chain(last) {
            if !folders.contains(&folder) {
                folders.push(folder);
            }
        }
        folders
    }

    /// Where a person's Pi is put. A background service gets a short PATH without most of
    /// these folders.
    fn pi_folders(&self) -> Vec<PathBuf> {
        let windows = self.platform == SearchPlatform::Windows;
        let below = |base: Option<&Path>, folder: &str| {
            base.filter(|base| base.is_absolute()).map(|base| {
                folder
                    .split('/')
                    .fold(base.to_owned(), |at, part| at.join(part))
            })
        };
        let of_the_person = [
            below(self.home, ".local/bin"),
            // Where Pi's own installer puts it.
            below(self.home, ".pi/agent/bin"),
            below(self.home, ".bun/bin"),
        ];
        let shared = self.shared_dirs.iter().filter(|_| !windows);
        let of_package_managers = [
            below(self.home, ".npm-global/bin").filter(|_| !windows),
            below(self.app_data, "npm").filter(|_| windows),
            self.volta(find::PACKAGE),
        ];
        let person = of_the_person.into_iter().flatten();
        person
            .chain(shared.cloned())
            .chain(of_package_managers.into_iter().flatten())
            .collect()
    }

    /// Where OpenCode's ways to install it put its entry. A background service gets a short
    /// PATH without most of them.
    fn opencode_folders(&self) -> Vec<PathBuf> {
        let windows = self.platform == SearchPlatform::Windows;
        let mut folders = Vec::new();
        let home = self.home.filter(|home| home.is_absolute());
        let mut in_home = |parts: &[&str]| {
            folders.extend(home.map(|home| parts.iter().fold(home.to_owned(), |p, n| p.join(n))));
        };
        // OpenCode's own install script.
        in_home(&[".opencode", "bin"]);
        // Programs that a person puts there by hand, and links from other installers.
        in_home(&[".local", "bin"]);
        // `bun add --global`.
        in_home(&[".bun", "bin"]);
        if windows {
            // `npm install --global`.
            let npm = self.app_data.filter(|dir| dir.is_absolute());
            folders.extend(npm.map(|dir| dir.join("npm")));
            folders.extend(home.map(|home| home.join("scoop").join("shims")));
            folders.extend(self.volta("@opencode/cli"));
            return folders;
        }
        // The usual prefix for a global npm folder that needs no administrator.
        in_home(&[".npm-global", "bin"]);
        folders.extend(self.volta("@opencode/cli"));
        folders.extend(self.shared_dirs.iter().cloned());
        folders
    }

    /// Where Volta puts the commands of npm's `package`. What it has in PATH under their names
    /// starts Volta, which then starts them.
    fn volta(&self, package: &str) -> Option<PathBuf> {
        let absolute =
            |folder: Option<&Path>| folder.filter(|it| it.is_absolute()).map(Path::to_owned);
        let packages = |volta: PathBuf| {
            ["tools", "image", "packages"]
                .into_iter()
                .chain(package.split('/'))
                .fold(volta, |path, name| path.join(name))
        };
        match self.platform {
            SearchPlatform::Unix => Some(packages(absolute(self.home)?.join(".volta")).join("bin")),
            // There npm puts a package's commands beside its `node_modules`.
            SearchPlatform::Windows => Some(packages(absolute(self.local_app_data)?.join("Volta"))),
        }
    }

    /// Whether a file stands where a copy of `harness` would, without starting it.
    pub(crate) fn any_copy(&self, harness: DiscoverableHarness) -> bool {
        self.candidates(harness).any(|path| match harness {
            DiscoverableHarness::OpenCode | DiscoverableHarness::ClaudeCode => {
                behind(harness, path).is_some_and(|program| program.is_file())
            }
            // What a package manager put there says its version without being started.
            DiscoverableHarness::Pi => {
                path.is_file()
                    && find::package(&path).is_ok_and(|package| package.refusal().is_none())
            }
            _ => path.is_file(),
        })
    }
}

/// The program that `entry` starts, where a package manager can have put a script or a launcher
/// there; every other entry is the program itself. `None` when it can't be told.
fn behind(harness: DiscoverableHarness, entry: PathBuf) -> Option<PathBuf> {
    match harness {
        DiscoverableHarness::OpenCode => program_entry::opencode(&entry),
        DiscoverableHarness::ClaudeCode if entry.extension().is_some_and(|kind| kind == "cmd") => {
            program_entry::claude_code(&entry)
        }
        _ => Some(entry),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Source {
    Config,
    Person,
    Thalamus,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SelectionMode {
    Status,
    Launch,
}

pub struct SelectionRequest<'a> {
    pub harness: DiscoverableHarness,
    pub paths: SearchPaths<'a>,
    pub data_root: &'a Path,
    pub explicit: Option<&'a Path>,
    pub mode: SelectionMode,
}

/// The caller supplies only the selected install record, not rollback or extra copies.
/// For launch, the supplier must acquire a guard that prevents removal of the version
/// before inspecting the managed path, then return it in `guard`.
pub struct PrivateCandidate<G> {
    pub version: String,
    /// Path relative to the selected version directory.
    pub entry: PathBuf,
    /// The sign-in plugins installed with OpenCode; empty for every other harness.
    pub sign_ins: Vec<SignInPlugin>,
    pub guard: Option<G>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Selected<'list, G> {
    pub source: Source,
    pub path: PathBuf,
    pub version: String,
    pub label: Label<'list>,
    /// [`PrivateCandidate::sign_ins`].
    pub sign_ins: Vec<SignInPlugin>,
    /// The name of the version's folder, for a copy that Thalamus installed.
    pub installed: Option<String>,
    /// A caller launching a private copy keeps this until the host is proven gone.
    pub guard: Option<G>,
}

/// Why a copy can't be used, with the cause an app keys its own text on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unusable {
    pub reason: String,
    pub cause: FailureCause,
    pub(crate) fact: Option<Box<crate::causes::HarnessCause>>,
}

impl Unusable {
    pub fn new(cause: FailureCause, reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
            cause,
            fact: None,
        }
    }
}

impl From<InstallError> for Unusable {
    fn from(error: InstallError) -> Self {
        Self {
            reason: error.reason,
            cause: error.cause,
            fact: error.fact.map(Box::new),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum FailureKind<'list> {
    Failed(Unusable),
    /// By the list, or because this build can't run that version.
    KnownBroken {
        version: String,
        reason: Cow<'list, str>,
        listed: bool,
    },
}

#[derive(Debug, PartialEq, Eq)]
pub struct Failure<'list> {
    pub source: Source,
    pub path: Option<PathBuf>,
    pub kind: FailureKind<'list>,
}

impl Failure<'_> {
    pub fn reason(&self) -> &str {
        match &self.kind {
            FailureKind::Failed(why) => &why.reason,
            FailureKind::KnownBroken { reason, .. } => reason,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Selection<'list, G> {
    Ready(Selected<'list, G>),
    Broken(Failure<'list>),
    NotInstalled,
}

impl<G> Selection<'_, G> {
    pub fn error_code(&self) -> Option<&'static str> {
        match self {
            Self::Ready(_) => None,
            Self::Broken(_) => Some(errors::HARNESS_BROKEN),
            Self::NotInstalled => Some(errors::HARNESS_NOT_INSTALLED),
        }
    }
}

/// Probe candidate files in selection order with the caller's bounded probe and pass its
/// version to the supplied label function. Read install state only after personal copies
/// are exhausted and only if there is no explicit path. A supplier error describes an
/// unusable Thalamus copy. The probe future owns any candidate path it needs across an await.
pub async fn select<'list, G, P: Future<Output = Result<String, Unusable>>>(
    request: SelectionRequest<'_>,
    selected_private: impl FnOnce() -> Result<Option<PrivateCandidate<G>>, Unusable>,
    mut probe: impl FnMut(&Path) -> P,
    mut label: impl FnMut(Harness, &str) -> Label<'list>,
) -> Selection<'list, G> {
    let harness = Harness::from(request.harness);
    let managed = ManagedPaths::new(request.data_root);
    if let Some(path) = request.explicit {
        let source = Source::Config;
        let result = match external_file(&managed, source, path, Some(harness)) {
            Ok(true) => {
                probe_path(source, path.into(), None, probe(path), harness, &mut label).await
            }
            Ok(false) => unreachable!("an explicit path is never skipped"),
            Err(reason) => Err(failed(source, Some(path.into()), reason)),
        };
        return match result {
            Ok(copy) => Selection::Ready(copy),
            Err(failure) => Selection::Broken(failure),
        };
    }

    let mut first_failure = None;
    let mut looked_at = HashSet::new();
    for entry in request.paths.candidates(request.harness) {
        let source = Source::Person;
        let Some(path) = behind(request.harness, entry) else {
            continue;
        };
        // Two entries, or a folder that is in PATH and among the usual ones, can lead to the
        // same program, and each one is asked for its version.
        if request.harness == DiscoverableHarness::OpenCode
            && !looked_at.insert(path.canonicalize().ok())
        {
            continue;
        }
        let result = match external_file(&managed, source, &path, None) {
            Ok(true) => {
                let probing = probe(&path);
                probe_path(source, path, None, probing, harness, &mut label).await
            }
            Ok(false) => continue,
            Err(reason) => Err(failed(source, Some(path), reason)),
        };
        match result {
            Ok(copy) => return Selection::Ready(copy),
            Err(failure) => {
                first_failure.get_or_insert(failure);
            }
        }
    }

    let source = Source::Thalamus;
    let result = match selected_private() {
        Ok(None) => return first_failure.map_or(Selection::NotInstalled, Selection::Broken),
        Err(reason) => Err(failed(source, None, reason)),
        Ok(Some(PrivateCandidate {
            version,
            entry,
            sign_ins,
            guard,
        })) => {
            let folder = request
                .data_root
                .join("harnesses")
                .join(harness.as_str())
                .join(&version);
            let path = folder.join(&entry);
            if request.mode == SelectionMode::Launch && guard.is_none() {
                Err(failed(
                    source,
                    Some(path),
                    Unusable::new(
                        FailureCause::Internal,
                        "private launch requires a version pin",
                    ),
                ))
            } else {
                match private_entry(request.data_root, harness, &version, &entry) {
                    Ok(()) => {
                        let probing = probe(&path);
                        probe_path(source, path, guard, probing, harness, &mut label)
                            .await
                            .map(|copy| Selected {
                                sign_ins,
                                installed: Some(version),
                                ..copy
                            })
                    }
                    Err(reason) => Err(failed(source, Some(path), reason)),
                }
            }
        }
    };
    match result {
        Ok(copy) => Selection::Ready(copy),
        Err(failure) => Selection::Broken(first_failure.unwrap_or(failure)),
    }
}

async fn probe_path<'list, G>(
    source: Source,
    path: PathBuf,
    guard: Option<G>,
    probing: impl Future<Output = Result<String, Unusable>>,
    harness: Harness,
    label: &mut impl FnMut(Harness, &str) -> Label<'list>,
) -> Result<Selected<'list, G>, Failure<'list>> {
    let version = probing.await.map_err(|reason| Failure {
        source,
        path: Some(path.clone()),
        kind: FailureKind::Failed(reason),
    })?;
    let label = label(harness, &version);
    let broken = match label {
        // The same sentence for each of them, whatever the list says.
        _ if harness == Harness::Pi && harness.unsupported(&version).is_some() => harness
            .unsupported(&version)
            .map(|why| (Cow::Owned(why), false)),
        Label::KnownBroken { reason } => Some((Cow::Borrowed(reason), true)),
        Label::NotVerifiedYet => harness
            .unsupported(&version)
            .map(|why| (Cow::Owned(why), false)),
        // A later list can verify versions that this build's launcher doesn't start.
        Label::Verified if harness == Harness::OpenCode => harness
            .unsupported(&version)
            .map(|why| (Cow::Owned(why), false)),
        Label::Verified => None,
    };
    if let Some((reason, listed)) = broken {
        return Err(Failure {
            source,
            path: Some(path),
            kind: FailureKind::KnownBroken {
                listed,
                version,
                reason,
            },
        });
    }
    Ok(Selected {
        source,
        path,
        version,
        label,
        sign_ins: Vec::new(),
        installed: None,
        guard,
    })
}

fn failed(source: Source, path: Option<PathBuf>, why: Unusable) -> Failure<'static> {
    Failure {
        source,
        path,
        kind: FailureKind::Failed(why),
    }
}

pub(crate) fn check_explicit(
    data_root: &Path,
    path: &Path,
    harness: Option<Harness>,
) -> Result<(), Unusable> {
    external_file(&ManagedPaths::new(data_root), Source::Config, path, harness).map(|_| ())
}

fn external_file(
    managed: &ManagedPaths,
    source: Source,
    path: &Path,
    harness: Option<Harness>,
) -> Result<bool, Unusable> {
    let doesnt_start = |reason: String| Unusable::new(FailureCause::DoesntStart, reason);
    let config = source == Source::Config;
    if !path.is_absolute() {
        return Err(doesnt_start(format!(
            "{} is not an absolute path",
            path.display()
        )));
    }
    let entry = fs::symlink_metadata(path);
    if !config
        && entry.as_ref().is_err_and(|error| {
            matches!(
                error.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            )
        })
    {
        return Ok(false);
    }
    if managed.includes(path) {
        return if config {
            Err(Unusable::new(
                FailureCause::UnsafePath,
                format!("{} is in Thalamus managed storage", path.display()),
            ))
        } else {
            Ok(false)
        };
    }
    // A dangling link is an unusable candidate, not an absent directory entry.
    let file = entry
        .and_then(|entry| {
            if entry.is_file() || entry.is_dir() {
                Ok(entry)
            } else {
                fs::metadata(path)
            }
        })
        .map_err(|error| {
            let mut failed = doesnt_start(format!("{}: {error}", path.display()));
            if matches!(
                error.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            ) {
                failed.fact = harness.map(|harness| {
                    Box::new(crate::causes::HarnessCause::ProgramMissing {
                        program: crate::causes::Thing(harness.as_str()),
                    })
                });
            }
            failed
        })?;
    if file.is_file() {
        Ok(true)
    } else if !config && file.is_dir() {
        Ok(false)
    } else {
        Err(doesnt_start(format!(
            "{} is not a regular file",
            path.display()
        )))
    }
}

struct ManagedPaths(Vec<PathBuf>);

impl ManagedPaths {
    fn new(data_root: &Path) -> Self {
        let found = data_root.join("harnesses");
        let mut roots = vec![found.clone()];
        if let Ok(resolved) = data_root.canonicalize() {
            roots.push(resolved.join("harnesses"));
        }
        // A symlinked harnesses directory is unsafe, but must not claim as managed
        // every independent installation under the outside directory it points to.
        if fs::symlink_metadata(&found).is_ok_and(|entry| private_fs::directory(&entry)) {
            if let Ok(resolved) = found.canonicalize() {
                roots.push(resolved);
            }
        }
        Self(roots)
    }

    fn includes(&self, path: &Path) -> bool {
        let under_root = |path: &Path| self.0.iter().any(|root| path.starts_with(root));
        let mut seen = HashSet::new();
        let mut pending = vec![path.to_path_buf()];
        while let Some(path) = pending.pop() {
            if !seen.insert(path.clone()) {
                continue;
            }
            if under_root(&path) {
                return true;
            }
            for prefix in path.ancestors() {
                if prefix
                    .canonicalize()
                    .is_ok_and(|resolved| under_root(&resolved))
                {
                    return true;
                }
                // A symlink can point into storage and then immediately back out.
                // A fully resolved prefix alone cannot reveal that intermediate path.
                if let Ok(target) = fs::read_link(prefix) {
                    if target.is_absolute() {
                        pending.push(target);
                    } else if let Some(parent) = prefix.parent().and_then(|p| p.canonicalize().ok())
                    {
                        pending.push(parent.join(target));
                    }
                }
            }
        }
        false
    }
}

fn private_entry(
    root: &Path,
    harness: Harness,
    version: &str,
    entry: &Path,
) -> Result<(), Unusable> {
    if !safe_version_component(version) {
        return Err(unsafe_path(format!(
            "unsafe private version directory name {version:?}"
        )));
    }
    if entry.as_os_str().is_empty() || !entry.components().all(private_entry_component) {
        return Err(unsafe_path(format!(
            "unsafe private executable entry {}",
            entry.display()
        )));
    }
    check_private_type(root, private_fs::directory, "directory")?;
    let mut path = root.to_path_buf();
    for part in ["harnesses", harness.as_str(), version] {
        path.push(part);
        check_private_type(&path, private_fs::directory, "directory")?;
    }
    let mut parts = entry.components().peekable();
    while let Some(part) = parts.next() {
        path.push(part.as_os_str());
        if parts.peek().is_some() {
            check_private_type(&path, private_fs::directory, "directory")?;
        } else {
            check_private_type(&path, private_fs::regular, "regular file")?;
        }
    }
    Ok(())
}

fn private_entry_component(part: Component<'_>) -> bool {
    let Component::Normal(name) = part else {
        return false;
    };
    let bytes = name.as_encoded_bytes();
    // Windows can interpret a drive prefix or stream name inside a relative path,
    // and Win32 may trim trailing spaces and dots during a lookup.
    !bytes.contains(&b':') && !matches!(bytes.last(), Some(b' ' | b'.'))
}

fn check_private_type(
    path: &Path,
    allowed: fn(&fs::Metadata) -> bool,
    expected: &str,
) -> Result<(), Unusable> {
    match fs::symlink_metadata(path) {
        Ok(entry) if allowed(&entry) => Ok(()),
        Ok(_) => Err(unsafe_path(format!(
            "unsafe private path {}: expected a {expected} without symlinks",
            path.display()
        ))),
        Err(error) => Err(unsafe_path(format!(
            "unsafe private path {}: {error}",
            path.display()
        ))),
    }
}

fn unsafe_path(reason: String) -> Unusable {
    Unusable::new(FailureCause::UnsafePath, reason)
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use std::{
        cell::{Cell, RefCell},
        future::{pending, poll_fn, ready, Future, Ready},
        os::unix::fs::symlink,
        task::Poll,
    };

    use super::*;

    const CLAUDE: &str = "claude.exe";
    const GOOD: &str = "3.4.5";

    fn file(dir: &Path, name: &str) -> PathBuf {
        fs::create_dir_all(dir).unwrap();
        let path = dir.join(name);
        fs::write(&path, "path fixture, never executed").unwrap();
        path
    }

    fn request<'a>(root: &'a Path, path_dirs: &'a [PathBuf]) -> SelectionRequest<'a> {
        SelectionRequest {
            harness: DiscoverableHarness::ClaudeCode,
            paths: SearchPaths {
                platform: SearchPlatform::Windows,
                path_dirs,
                home: None,
                local_app_data: None,
                app_data: None,
                program_files: None,
                data_home: None,
                shared_dirs: &[],
                login_dirs: &[],
            },
            data_root: root,
            explicit: None,
            mode: SelectionMode::Status,
        }
    }

    fn absent() -> Result<Option<PrivateCandidate<()>>, Unusable> {
        Ok(None)
    }

    fn never(path: &Path) -> Ready<Result<String, Unusable>> {
        panic!("must never probe {}", path.display());
    }

    fn label(_: Harness, version: &str) -> Label<'static> {
        match version {
            GOOD => Label::Verified,
            "1" => Label::KnownBroken {
                reason: "version 1 cannot resume",
            },
            _ => Label::NotVerifiedYet,
        }
    }

    #[test]
    fn discovery_paths_follow_the_platform_search_order() {
        let shared_dirs = SHARED_DIRS.map(PathBuf::from);
        let temp = tempfile::tempdir().unwrap();
        let path_dirs = [
            temp.path().join("z"),
            "relative".into(),
            temp.path().join("a"),
        ];
        let home = temp.path().join("home");
        let local = temp.path().join("appdata");
        // Model the Windows directories on the Linux fixture filesystem. The
        // executable architecture doesn't change its search name or location.
        for (target, platform) in [
            ("darwin-arm64", SearchPlatform::Unix),
            ("darwin-x64", SearchPlatform::Unix),
            ("win32-x64", SearchPlatform::Windows),
            ("win32-arm64", SearchPlatform::Windows),
            ("linux-x64", SearchPlatform::Unix),
            ("linux-arm64", SearchPlatform::Unix),
        ] {
            let paths = SearchPaths {
                platform,
                path_dirs: &path_dirs,
                home: Some(&home),
                local_app_data: Some(&local),
                app_data: None,
                program_files: None,
                data_home: None,
                shared_dirs: &shared_dirs,
                login_dirs: &[],
            };
            for (harness, key, unix_names, win_names) in [
                (
                    DiscoverableHarness::ClaudeCode,
                    "claude-code",
                    &["claude"][..],
                    &["claude.exe", "claude.cmd"][..],
                ),
                (
                    DiscoverableHarness::Antigravity,
                    "antigravity",
                    &["agy", "antigravity"][..],
                    &["agy.exe", "antigravity.exe"][..],
                ),
            ] {
                let mut dirs = vec![
                    path_dirs[0].clone(),
                    path_dirs[2].clone(),
                    home.join(".local/bin"),
                ];
                let names = match platform {
                    SearchPlatform::Unix => {
                        dirs.extend(shared_dirs.clone());
                        unix_names
                    }
                    SearchPlatform::Windows => {
                        dirs.push(local.join("Programs").join(key));
                        if harness == DiscoverableHarness::ClaudeCode {
                            let volta = local.join("Volta/tools/image/packages");
                            dirs.push(volta.join("@anthropic-ai/claude-code"));
                        }
                        win_names
                    }
                };
                let expected: Vec<_> = dirs
                    .iter()
                    .flat_map(|dir| names.iter().map(|name| dir.join(name)))
                    .collect();
                assert_eq!(
                    paths.candidates(harness).collect::<Vec<_>>(),
                    expected,
                    "{target}: {key}"
                );
            }
        }
    }

    #[test]
    fn pi_is_looked_for_in_path_and_then_where_package_managers_put_it() {
        let shared_dirs = SHARED_DIRS.map(PathBuf::from);
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path().join("home");
        let app_data = temp.path().join("roaming");
        let local = temp.path().join("local");
        // A folder that is in PATH as well is looked at once, at its place in PATH.
        let path_dirs = [temp.path().join("first"), home.join(".bun/bin")];
        let login_dirs = [home.join(".nvm/versions/node/v24.1.0/bin")];
        let search = |platform| {
            SearchPaths {
                platform,
                path_dirs: &path_dirs,
                home: Some(&home),
                local_app_data: Some(&local),
                app_data: Some(&app_data),
                program_files: None,
                data_home: None,
                shared_dirs: &shared_dirs,
                login_dirs: &login_dirs,
            }
            .candidates(DiscoverableHarness::Pi)
            .collect::<Vec<_>>()
        };
        // macOS and Linux are searched alike.
        assert_eq!(
            search(SearchPlatform::Unix),
            [
                path_dirs[0].join("pi"),
                path_dirs[1].join("pi"),
                home.join(".local/bin/pi"),
                home.join(".pi/agent/bin/pi"),
                PathBuf::from("/opt/homebrew/bin/pi"),
                PathBuf::from("/usr/local/bin/pi"),
                shared_dirs[2].join("pi"),
                home.join(".npm-global/bin/pi"),
                home.join(".volta/tools/image/packages/@earendil-works/pi-coding-agent/bin/pi"),
                login_dirs[0].join("pi"),
            ]
        );
        let folders = [
            path_dirs[0].clone(),
            path_dirs[1].clone(),
            home.join(".local/bin"),
            home.join(".pi/agent/bin"),
            app_data.join("npm"),
            local.join("Volta/tools/image/packages/@earendil-works/pi-coding-agent"),
            login_dirs[0].clone(),
        ];
        let expected: Vec<_> = folders
            .iter()
            .flat_map(|dir| [dir.join("pi.cmd"), dir.join("pi.exe")])
            .collect();
        assert_eq!(search(SearchPlatform::Windows), expected);
    }

    #[test]
    fn opencode_is_looked_for_where_its_installers_put_it() {
        let shared_dirs = SHARED_DIRS.map(PathBuf::from);
        let temp = tempfile::tempdir().unwrap();
        let path_dirs = [temp.path().join("path"), "relative".into()];
        let home = temp.path().join("home");
        let app_data = temp.path().join("roaming");
        let local = temp.path().join("local");
        let login_dirs = [temp.path().join("terminal")];
        let paths = |platform| SearchPaths {
            platform,
            path_dirs: &path_dirs,
            home: Some(&home),
            local_app_data: Some(&local),
            app_data: Some(&app_data),
            program_files: None,
            data_home: None,
            shared_dirs: &shared_dirs,
            login_dirs: &login_dirs,
        };
        for (platform, folders, names) in [
            (
                SearchPlatform::Unix,
                vec![
                    path_dirs[0].clone(),
                    home.join(".opencode/bin"),
                    home.join(".local/bin"),
                    home.join(".bun/bin"),
                    home.join(".npm-global/bin"),
                    home.join(".volta/tools/image/packages/@opencode/cli/bin"),
                    shared_dirs[0].clone(),
                    shared_dirs[1].clone(),
                    shared_dirs[2].clone(),
                    login_dirs[0].clone(),
                ],
                &["opencode", "opencode2"][..],
            ),
            (
                SearchPlatform::Windows,
                vec![
                    path_dirs[0].clone(),
                    home.join(".opencode/bin"),
                    home.join(".local/bin"),
                    home.join(".bun/bin"),
                    app_data.join("npm"),
                    home.join("scoop/shims"),
                    local.join("Volta/tools/image/packages/@opencode/cli"),
                    login_dirs[0].clone(),
                ],
                &[
                    "opencode.exe",
                    "opencode.cmd",
                    "opencode2.exe",
                    "opencode2.cmd",
                ][..],
            ),
        ] {
            let expected: Vec<_> = folders
                .iter()
                .flat_map(|dir| names.iter().map(|name| dir.join(name)))
                .collect();
            let paths = paths(platform);
            let found = paths.candidates(DiscoverableHarness::OpenCode);
            assert_eq!(found.collect::<Vec<_>>(), expected);
        }
    }

    /// npm puts a script into the PATH on Windows, and the program into its package.
    #[tokio::test]
    async fn a_claude_code_of_npm_is_found_behind_its_script() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let folders = [root.join("shims"), root.join("npm")];
        // Volta's own script says nothing of the program.
        file(&folders[0], "claude.cmd");
        fs::write(
            file(&folders[1], "claude.cmd"),
            "@ECHO off\r\nSET dp0=%~dp0\r\n\"%dp0%\\node_modules\\@anthropic-ai\\claude-code\\bin\\claude.exe\"   %*\r\n",
        )
        .unwrap();
        let search = async || {
            let probe = |path: &Path| {
                assert!(path.ends_with("claude.exe"), "{}", path.display());
                ready(Ok(GOOD.to_owned()))
            };
            select(request(&root, &folders), absent, probe, label).await
        };
        assert_eq!(search().await, Selection::NotInstalled);
        let program = folders[1].join("node_modules/@anthropic-ai/claude-code/bin/claude.exe");
        fs::create_dir_all(program.parent().unwrap()).unwrap();
        fs::write(&program, b"MZ and more").unwrap();
        let Selection::Ready(found) = search().await else {
            panic!("not found")
        };
        assert_eq!((found.path, found.source), (program, Source::Person));
        assert!(request(&root, &folders)
            .paths
            .any_copy(DiscoverableHarness::ClaudeCode));
    }

    /// A program of one's own for each of the entries `(path, version)`, found through PATH.
    async fn opencode(entries: &[(&str, &str)]) -> (Selection<'static, ()>, Vec<PathBuf>) {
        let temp = tempfile::tempdir().unwrap();
        let mut dirs: Vec<PathBuf> = Vec::new();
        for (path, version) in entries {
            let path = temp.path().join(path);
            let dir = path.parent().unwrap().to_owned();
            fs::create_dir_all(&dir).unwrap();
            fs::write(path, format!("#!/bin/sh\n{STAND_IN}\n{version}")).unwrap();
            if !dirs.contains(&dir) {
                dirs.push(dir);
            }
        }
        // The same folder again, as the usual ones often are in PATH too.
        dirs.extend(dirs.clone());
        let asked = RefCell::new(Vec::new());
        let found = select(
            SelectionRequest {
                harness: DiscoverableHarness::OpenCode,
                paths: SearchPaths {
                    platform: SearchPlatform::Unix,
                    path_dirs: &dirs,
                    home: None,
                    local_app_data: None,
                    app_data: None,
                    program_files: None,
                    data_home: None,
                    shared_dirs: &[],
                    login_dirs: &[],
                },
                ..request(temp.path(), &dirs)
            },
            absent,
            |path| {
                let path = path.strip_prefix(temp.path()).unwrap().to_owned();
                let text = fs::read_to_string(temp.path().join(&path)).unwrap();
                asked.borrow_mut().push(path);
                ready(match text.lines().nth(2) {
                    Some("silent") => Err(unusable("it doesn't answer")),
                    Some(version) => Ok(version.to_owned()),
                    None => unreachable!(),
                })
            },
            |_, version| match version {
                "2.6.6" => Label::KnownBroken {
                    reason: "2.6.6 loses replies",
                },
                "2.3.0" | "2.6.7" => Label::Verified,
                _ => Label::NotVerifiedYet,
            },
        )
        .await;
        (found, asked.into_inner())
    }

    #[tokio::test]
    async fn an_opencode_that_is_too_old_does_not_end_the_search() {
        for entries in [
            [("a/opencode", "1.19.5"), ("a/opencode2", "2.6.7")],
            [("a/opencode", "1.19.5"), ("b/opencode", "2.3.2")],
            [("a/opencode", "2.6.6"), ("b/opencode2", "2.99.0")],
            [("a/opencode", "silent"), ("b/opencode2", "2.99.0")],
            [("a/opencode", "1.19.5"), ("b/opencode2", "3.0.0")],
        ] {
            let (found, _) = opencode(&entries).await;
            let Selection::Ready(copy) = found else {
                panic!("{entries:?}: {found:?}")
            };
            let (path, version) = entries[1];
            assert!(copy.path.ends_with(path), "{:?}", copy.path);
            assert_eq!(
                (copy.source, copy.version.as_str()),
                (Source::Person, version)
            );
            let verified = version == "2.6.7";
            assert_eq!(copy.label == Label::Verified, verified, "{version}");
        }
    }

    #[tokio::test]
    async fn without_a_usable_opencode_the_first_one_found_says_why() {
        for (entries, reason) in [
            (
                [("a/opencode", "1.19.5"), ("b/opencode", "2.3.1")],
                "OpenCode 1.19.5 is too old for CortexKit. It needs OpenCode 2.",
            ),
            (
                // Whatever a list says of it.
                [("a/opencode", "2.3.0"), ("b/opencode", "1.19.5")],
                "OpenCode 2.3.0 is too old for CortexKit. It needs OpenCode 2.3.2 or later.",
            ),
        ] {
            let (found, asked) = opencode(&entries).await;
            let Selection::Broken(failure) = found else {
                panic!("{entries:?}: {found:?}")
            };
            assert_eq!(failure.reason(), reason);
            assert_eq!(asked, entries.map(|(path, _)| PathBuf::from(path)));
        }
    }

    fn unusable(reason: &str) -> Unusable {
        Unusable::new(FailureCause::DoesntStart, reason)
    }

    #[tokio::test]
    async fn discovery_tries_both_names_before_advancing_to_the_next_directory() {
        let temp = tempfile::tempdir().unwrap();
        let dirs = [temp.path().join("first"), temp.path().join("second")];
        let first = file(&dirs[0], "agy.exe");
        let same_dir = file(&dirs[0], "antigravity.exe");
        file(&dirs[1], "agy.exe");
        let calls = RefCell::new(Vec::new());
        let found = select(
            SelectionRequest {
                harness: DiscoverableHarness::Antigravity,
                ..request(temp.path(), &dirs)
            },
            || -> Result<Option<PrivateCandidate<()>>, Unusable> {
                panic!("a usable PATH copy never reads private install state")
            },
            |path| {
                calls.borrow_mut().push(path.to_owned());
                ready(if path == first {
                    Err(unusable("agy failed to start"))
                } else {
                    Ok("3.preview".into())
                })
            },
            |harness, version| {
                assert_eq!(harness, Harness::Antigravity);
                assert_eq!(version, "3.preview");
                label(harness, version)
            },
        )
        .await;
        assert_eq!(
            found,
            Selection::Ready(Selected {
                source: Source::Person,
                path: same_dir.clone(),
                version: "3.preview".into(),
                label: Label::NotVerifiedYet,
                sign_ins: Vec::new(),
                installed: None,
                guard: None,
            })
        );
        assert_eq!(calls.into_inner(), [first, same_dir]);
    }

    #[tokio::test]
    async fn discovery_refuses_an_unusable_explicit_path_without_fallback() {
        let temp = tempfile::tempdir().unwrap();
        let dirs = [temp.path().join("person")];
        file(&dirs[0], CLAUDE);
        let missing = temp.path().join("missing");
        let broken = file(temp.path(), "broken");
        let known_broken = file(temp.path(), "known-broken");
        let calls = RefCell::new(Vec::new());
        for (explicit, reason, version) in [
            (&missing, "missing", None),
            (&dirs[0], "not a regular file", None),
            (&broken, "explicit probe deadline", None),
            (&known_broken, "version 1 cannot resume", Some("1")),
        ] {
            let found = select(
                SelectionRequest {
                    explicit: Some(explicit),
                    ..request(temp.path(), &dirs)
                },
                || -> Result<Option<PrivateCandidate<()>>, Unusable> {
                    panic!("an explicit path never reads install state")
                },
                |path| {
                    calls.borrow_mut().push(path.to_owned());
                    ready(if path == broken {
                        Err(unusable("explicit probe deadline"))
                    } else {
                        Ok("1".into())
                    })
                },
                label,
            )
            .await;
            assert_eq!(found.error_code(), Some("harness_broken"));
            let Selection::Broken(failure) = found else {
                unreachable!()
            };
            assert_eq!(failure.source, Source::Config);
            assert_eq!(failure.path.as_deref(), Some(explicit.as_path()));
            assert!(failure.reason().contains(reason), "{}", failure.reason());
            match failure.kind {
                FailureKind::KnownBroken {
                    version: actual, ..
                } => assert_eq!(Some(actual.as_str()), version),
                _ => assert!(version.is_none()),
            }
        }
        assert_eq!(calls.into_inner(), [broken, known_broken]);
    }

    #[tokio::test]
    async fn discovery_an_explicit_winner_never_checks_personal_or_private_copies() {
        let temp = tempfile::tempdir().unwrap();
        let dirs = [temp.path().join("person")];
        file(&dirs[0], CLAUDE);
        let explicit = file(temp.path(), "explicit");
        let found = select(
            SelectionRequest {
                explicit: Some(&explicit),
                ..request(temp.path(), &dirs)
            },
            || -> Result<Option<PrivateCandidate<()>>, Unusable> {
                panic!("an explicit path never reads install state")
            },
            |path| {
                assert_eq!(path, explicit);
                ready(Ok(GOOD.into()))
            },
            label,
        )
        .await;
        assert_eq!(
            found,
            Selection::Ready(Selected {
                source: Source::Config,
                path: explicit,
                version: GOOD.into(),
                label: Label::Verified,
                sign_ins: Vec::new(),
                installed: None,
                guard: None,
            })
        );
    }

    #[tokio::test]
    async fn discovery_keeps_the_first_personal_failure_if_nothing_is_usable() {
        let temp = tempfile::tempdir().unwrap();
        let dirs = [temp.path().join("first"), temp.path().join("second")];
        let first = file(&dirs[0], CLAUDE);
        let second = file(&dirs[1], CLAUDE);
        let calls = RefCell::new(Vec::new());
        let private_read = Cell::new(false);
        let found = select(
            request(temp.path(), &dirs),
            || -> Result<Option<PrivateCandidate<()>>, Unusable> {
                assert_eq!(*calls.borrow(), [first.clone(), second.clone()]);
                private_read.set(true);
                Err(unusable("install_state_damaged: record is unreadable"))
            },
            |path| {
                calls.borrow_mut().push(path.to_owned());
                ready(if path == first {
                    Ok("1".into())
                } else {
                    Err(unusable("second probe failed"))
                })
            },
            label,
        )
        .await;
        assert!(private_read.get());
        assert_eq!(found.error_code(), Some("harness_broken"));
        assert_eq!(
            found,
            Selection::Broken(Failure {
                source: Source::Person,
                path: Some(first),
                kind: FailureKind::KnownBroken {
                    version: "1".into(),
                    reason: "version 1 cannot resume".into(),
                    listed: true,
                },
            })
        );
    }

    #[tokio::test]
    async fn discovery_distinguishes_absence_from_damage_and_a_dangling_copy() {
        let temp = tempfile::tempdir().unwrap();
        let dirs = [temp.path().join("empty"), temp.path().join("missing")];
        let entry = dirs[0].join(CLAUDE);
        fs::create_dir_all(&entry).unwrap();
        let found = select(request(temp.path(), &dirs), absent, never, label).await;
        assert_eq!(found.error_code(), Some("harness_not_installed"));

        let damage = "install_state_damaged: invalid selected record";
        let found = select(
            request(temp.path(), &dirs),
            || -> Result<Option<PrivateCandidate<()>>, Unusable> { Err(unusable(damage)) },
            never,
            label,
        )
        .await;
        assert_eq!(
            found,
            Selection::Broken(failed(Source::Thalamus, None, unusable(damage)))
        );

        fs::remove_dir(&entry).unwrap();
        symlink(temp.path().join("gone"), &entry).unwrap();
        let found = select(request(temp.path(), &dirs), absent, never, label).await;
        let Selection::Broken(failure) = found else {
            panic!("a dangling copy is broken: {found:?}")
        };
        assert!(failure.reason().contains(CLAUDE));
        assert_eq!(failure.path, Some(entry));
    }

    #[tokio::test]
    async fn discovery_rejects_managed_spellings_and_symlink_routes_out_of_the_tree() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("data");
        let version_dir = root.join("harnesses/claude-code/3.4.5/package");
        let person = file(&temp.path().join("person"), CLAUDE);
        fs::create_dir_all(&version_dir).unwrap();
        let managed_entry = version_dir.join(CLAUDE);
        symlink(&person, &managed_entry).unwrap();
        let path_alias = temp.path().join("path-alias");
        symlink(&version_dir, &path_alias).unwrap();
        let entry_alias = temp.path().join("entry-alias");
        fs::create_dir(&entry_alias).unwrap();
        symlink(&managed_entry, entry_alias.join(CLAUDE)).unwrap();
        let dirs = [version_dir, path_alias, entry_alias];
        let private_record = || -> Result<Option<PrivateCandidate<()>>, Unusable> {
            Ok(Some(PrivateCandidate {
                version: GOOD.into(),
                entry: format!("package/{CLAUDE}").into(),
                sign_ins: Vec::new(),
                guard: None,
            }))
        };
        let found = select(request(&root, &dirs), absent, never, label).await;
        assert_eq!(found, Selection::NotInstalled);
        let found = select(request(&root, &dirs), private_record, never, label).await;
        let Selection::Broken(failure) = found else {
            panic!("unsafe private copy: {found:?}")
        };
        assert_eq!(failure.source, Source::Thalamus);
        assert_eq!(failure.path.as_deref(), Some(managed_entry.as_path()));
        assert!(failure.reason().contains("without symlinks"));

        for dir in &dirs {
            let explicit = dir.join(CLAUDE);
            let found = select(
                SelectionRequest {
                    explicit: Some(&explicit),
                    ..request(&root, &dirs)
                },
                absent,
                never,
                label,
            )
            .await;
            let Selection::Broken(failure) = found else {
                panic!("explicit path entered storage: {found:?}")
            };
            assert_eq!(failure.source, Source::Config);
            assert!(failure.reason().contains("managed storage"));
        }

        // When the final file is itself in storage, an outside link is not personal either.
        fs::remove_file(&managed_entry).unwrap();
        fs::write(&managed_entry, "private fixture").unwrap();
        let found = select(request(&root, &dirs[2..]), absent, never, label).await;
        assert_eq!(found, Selection::NotInstalled);
    }

    #[tokio::test]
    async fn discovery_checks_each_private_directory_component_and_relative_entry() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("data");
        let outside = temp.path().join("outside");
        let outside_bin = file(&outside, CLAUDE);
        fs::create_dir(&root).unwrap();
        let full = root.join("harnesses/claude-code/3.4.5/package");

        for dir in [
            root.join("harnesses"),
            root.join("harnesses/claude-code"),
            root.join("harnesses/claude-code/3.4.5"),
            full.clone(),
        ] {
            symlink(&outside, &dir).unwrap();
            let found = select(
                request(&root, &[]),
                || Ok(Some(private(None::<()>))),
                never,
                label,
            )
            .await;
            let Selection::Broken(failure) = found else {
                panic!("unsafe parent {dir:?}: {found:?}")
            };
            assert!(
                failure.reason().contains("without symlinks"),
                "{}",
                failure.reason()
            );
            fs::remove_file(&dir).unwrap();
            fs::create_dir(&dir).unwrap();
        }
        for (version, entry) in [
            ("extra/3.4.5", PathBuf::from(CLAUDE)),
            (GOOD, outside_bin.clone()),
            (GOOD, PathBuf::from("../claude.exe")),
            (GOOD, PathBuf::from("package/C:claude.exe")),
            (GOOD, PathBuf::from("package/.. /claude.exe")),
        ] {
            let found = select(
                request(&root, &[]),
                || {
                    Ok(Some(PrivateCandidate {
                        version: version.into(),
                        entry,
                        sign_ins: Vec::new(),
                        guard: None::<()>,
                    }))
                },
                never,
                label,
            )
            .await;
            let Selection::Broken(failure) = found else {
                panic!("invalid record: {found:?}")
            };
            assert!(failure.reason().starts_with("unsafe private"));
        }

        fs::remove_dir_all(root.join("harnesses")).unwrap();
        symlink(&outside, root.join("harnesses")).unwrap();
        let dirs = [outside];
        let found = select(
            request(&root, &dirs),
            || -> Result<Option<PrivateCandidate<()>>, Unusable> {
                panic!("the independent PATH winner must bypass private state")
            },
            |path| {
                assert_eq!(path, outside_bin);
                ready(Ok(GOOD.into()))
            },
            label,
        )
        .await;
        assert!(matches!(
            found,
            Selection::Ready(Selected {
                source: Source::Person,
                ..
            })
        ));
    }

    fn private<G>(guard: Option<G>) -> PrivateCandidate<G> {
        PrivateCandidate {
            version: GOOD.into(),
            entry: format!("package/{CLAUDE}").into(),
            sign_ins: Vec::new(),
            guard,
        }
    }

    #[derive(Debug)]
    struct Pin<'a>(&'a Cell<bool>);

    impl Drop for Pin<'_> {
        fn drop(&mut self) {
            assert!(self.0.replace(false), "pin should have been held");
        }
    }

    fn pin(active: &Cell<bool>) -> Pin<'_> {
        assert!(!active.replace(true), "pin is already held");
        Pin(active)
    }

    #[tokio::test]
    async fn discovery_skips_known_broken_personal_copy_and_retains_the_private_winners_pin() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let dirs = [root.join("person")];
        let person = file(&dirs[0], CLAUDE);
        let installed = file(&root.join("harnesses/claude-code/3.4.5/package"), CLAUDE);
        let pinned = Cell::new(false);
        let found = select(
            SelectionRequest {
                mode: SelectionMode::Launch,
                ..request(root, &dirs)
            },
            || Ok(Some(private(Some(pin(&pinned))))),
            |path| {
                ready(if path == person {
                    assert!(
                        !pinned.get(),
                        "private pin should be taken only when reached"
                    );
                    Ok("1".into())
                } else {
                    assert_eq!(path, installed);
                    assert!(pinned.get(), "private probe requires the pin");
                    Ok(GOOD.into())
                })
            },
            label,
        )
        .await;
        let Selection::Ready(winner) = found else {
            panic!("expected a private winner: {found:?}")
        };
        assert_eq!(winner.source, Source::Thalamus);
        assert_eq!(winner.path, installed);
        assert_eq!(winner.label, Label::Verified);
        assert!(winner.guard.is_some() && pinned.get());
        drop(winner);
        assert!(!pinned.get());
    }

    #[tokio::test]
    async fn discovery_status_may_probe_without_a_pin_but_launch_may_not() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let installed = file(&root.join("harnesses/claude-code/3.4.5/package"), CLAUDE);
        let record = || Ok(Some(private(None::<()>)));
        let found = select(
            request(root, &[]),
            record,
            |path| {
                assert_eq!(path, installed);
                ready(Ok(GOOD.into()))
            },
            label,
        )
        .await;
        assert!(matches!(
            found,
            Selection::Ready(Selected {
                source: Source::Thalamus,
                guard: None,
                ..
            })
        ));

        let found = select(
            SelectionRequest {
                mode: SelectionMode::Launch,
                ..request(root, &[])
            },
            record,
            |_| async { panic!("private launch probed without a pin") },
            label,
        )
        .await;
        let Selection::Broken(failure) = found else {
            panic!("pinless private launch: {found:?}")
        };
        assert!(failure.reason().contains("requires a version pin"));
    }

    #[tokio::test]
    async fn discovery_drops_the_private_pin_on_rejection_or_probe_cancellation() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        file(&root.join("harnesses/claude-code/3.4.5/package"), CLAUDE);
        let pinned = Cell::new(false);
        let launch = || SelectionRequest {
            mode: SelectionMode::Launch,
            ..request(root, &[])
        };
        let record = || Ok(Some(private(Some(pin(&pinned)))));
        let found = select(launch(), record, |_| ready(Ok("1".into())), label).await;
        let Selection::Broken(failure) = found else {
            panic!("known broken private copy: {found:?}")
        };
        assert_eq!(failure.reason(), "version 1 cannot resume");
        assert!(!pinned.get());

        let mut selection = Box::pin(select(launch(), record, |_| pending(), label));
        poll_fn(|cx| {
            assert!(selection.as_mut().poll(cx).is_pending());
            assert!(pinned.get(), "the pin must be held during a pending probe");
            Poll::Ready(())
        })
        .await;
        drop(selection);
        assert!(!pinned.get());
    }
}
