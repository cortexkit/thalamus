//! The folders of the PATH that a person has in their terminal. Version managers such as nvm
//! and fnm, and npm with a prefix of the person's own, put programs where no list of usual
//! folders finds them, and a background service doesn't get that PATH. So the person's shell
//! is asked for it, once a program isn't found anywhere else. On Windows the registry has it.

use std::{
    path::{Path, PathBuf},
    sync::{Mutex, MutexGuard},
    time::Duration,
};

use tokio::time::Instant;

use crate::harness_versions::{read_file, replace_file};

/// The last answer, kept so that a program found with it is found right after a restart, and
/// by the doctor, which may not run programs.
const FILE: &str = "login-path.json";
const FILE_LIMIT: usize = 256 * 1024;
/// A person can install a version manager, or another Node with one, while the module runs.
pub(super) const ASK_AGAIN: Duration = Duration::from_secs(5 * 60);

pub(super) struct LoginShell {
    root: PathBuf,
    /// `None` until the file was read.
    folders: Mutex<Option<Vec<PathBuf>>>,
    /// When a shell was last asked. Held while it answers, so that one is asked at a time.
    asked: tokio::sync::Mutex<Option<Instant>>,
    #[cfg(all(unix, test))]
    pub(super) shells: Option<Vec<PathBuf>>,
    #[cfg(all(windows, test))]
    path: Option<std::ffi::OsString>,
}

/// Whether an earlier answer of this module process is enough.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Ask {
    Once,
    /// For a person who looks at the status or sets a program up, perhaps after having installed
    /// something.
    Again,
}

impl LoginShell {
    pub(super) fn new(root: PathBuf) -> Self {
        Self {
            root,
            folders: Mutex::default(),
            asked: Default::default(),
            #[cfg(all(unix, test))]
            shells: None,
            #[cfg(all(windows, test))]
            path: None,
        }
    }

    fn known(&self) -> MutexGuard<'_, Option<Vec<PathBuf>>> {
        self.folders
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// The folders of the last answer, or none.
    pub(super) fn folders(&self) -> Vec<PathBuf> {
        let read = || {
            let bytes = read_file(&self.root, FILE, FILE_LIMIT).ok()??;
            serde_json::from_slice(&bytes).ok()
        };
        self.known()
            .get_or_insert_with(|| read().unwrap_or_default())
            .clone()
    }

    /// The folders of the PATH that the person's shell sets up, if they aren't `known` ones.
    pub(super) async fn ask(&self, known: &[PathBuf], ask: Ask) -> Option<Vec<PathBuf>> {
        let mut asked = self.asked.lock().await;
        // Somebody else may have got an answer meanwhile.
        let folders = self.folders();
        if folders != known {
            return Some(folders);
        }
        if asked.is_some_and(|at| ask == Ask::Once || at.elapsed() < ASK_AGAIN) {
            return None;
        }
        let answer = self.answer().await;
        *asked = Some(Instant::now());
        let folders = answer.filter(|folders| folders != known)?;
        let written = serde_json::to_vec(&folders)
            .map_err(std::io::Error::from)
            .and_then(|bytes| replace_file(&self.root, FILE, &bytes));
        if let Err(error) = written {
            tracing::warn!(target: "lifecycle", %error, "the folders of the person's PATH can't be kept");
        }
        *self.known() = Some(folders.clone());
        Some(folders)
    }

    #[cfg(all(unix, test))]
    async fn answer(&self) -> Option<Vec<PathBuf>> {
        // The shell of the person who runs the tests isn't asked.
        unix::answer(self.shells.clone()?).await
    }

    #[cfg(all(unix, not(test)))]
    async fn answer(&self) -> Option<Vec<PathBuf>> {
        unix::answer(unix::shells()).await
    }

    #[cfg(all(windows, test))]
    async fn answer(&self) -> Option<Vec<PathBuf>> {
        // The registry of the computer that runs the tests isn't read.
        let path = self.path.clone()?;
        windows::answer(move || path).await
    }

    #[cfg(all(windows, not(test)))]
    async fn answer(&self) -> Option<Vec<PathBuf>> {
        windows::answer(windows::path).await
    }
}

/// The folders of `path` that exist, each once.
fn folders_of(path: &Path) -> Vec<PathBuf> {
    let mut folders = Vec::new();
    for folder in std::env::split_paths(path).filter(|folder| folder.is_absolute()) {
        // fnm gives every shell a folder of its own, a link that doesn't stay; what it leads to
        // does.
        #[cfg(unix)]
        let Ok(folder) = folder.canonicalize() else {
            continue;
        };
        if folder.is_dir() && folder.to_str().is_some() && !folders.contains(&folder) {
            folders.push(folder);
        }
    }
    folders
}

/// A new terminal on Windows gets the PATH that the registry has at that moment. A service has
/// the one of the moment it started, so it misses each folder that was added later.
#[cfg(windows)]
mod windows {
    use std::{ffi::OsString, path::PathBuf, time::Duration};

    use thalamus_harness::registry::{text, Hive};

    use super::folders_of;

    /// A folder on a network drive that is away can take long to answer.
    const LIMIT: Duration = Duration::from_secs(3);
    /// Where Windows keeps the computer's PATH and the person's, in the order in which it puts
    /// the two together.
    const PLACES: [(Hive, &str); 2] = [
        (
            Hive::Computer,
            r"SYSTEM\CurrentControlSet\Control\Session Manager\Environment",
        ),
        (Hive::User, "Environment"),
    ];

    #[cfg_attr(test, allow(dead_code))]
    pub(super) fn path() -> OsString {
        let mut parts = Vec::new();
        for (hive, key) in PLACES {
            match text(hive, key, "Path") {
                Ok(part) => parts.extend(part.filter(|part| !part.is_empty())),
                Err(error) => tracing::info!(target: "lifecycle", hive = hive.name(), %error,
                    "the registry didn't say which PATH the person has"),
            }
        }
        parts.join(";").into()
    }

    pub(super) async fn answer(
        read: impl FnOnce() -> OsString + Send + 'static,
    ) -> Option<Vec<PathBuf>> {
        let reading = tokio::task::spawn_blocking(move || folders_of(read().as_ref()));
        match tokio::time::timeout(LIMIT, reading).await {
            Ok(folders) => folders.ok(),
            Err(_) => {
                tracing::info!(target: "lifecycle", "a folder of the person's PATH didn't answer in time");
                None
            }
        }
    }
}

#[cfg(unix)]
mod unix {
    use std::{
        path::{Path, PathBuf},
        process::Stdio,
        time::Duration,
    };

    use tokio::{
        io::AsyncReadExt,
        process::Command,
        time::{timeout_at, Instant},
    };

    use super::folders_of;
    use crate::harness_install::end_group;

    const LIMIT: Duration = Duration::from_secs(3);
    /// What a person's shell may print on its start, before the answer.
    const OUTPUT_LIMIT: usize = 256 * 1024;
    const MARK: &str = "__CORTEXKIT_PATH__";
    /// Started by the shell itself, so that the question is the same whatever its language is.
    const QUESTION: &str =
        r#"/bin/sh -c 'printf "\n__CORTEXKIT_PATH__%s__CORTEXKIT_PATH__\n" "$PATH"'"#;
    /// What a shell's start files can need. The module's own environment holds what only it
    /// may use.
    const KEPT: [&str; 14] = [
        "HOME",
        "USER",
        "LOGNAME",
        "SHELL",
        "PATH",
        "TMPDIR",
        "LANG",
        "LC_ALL",
        "LC_CTYPE",
        "ZDOTDIR",
        "XDG_CONFIG_HOME",
        "XDG_DATA_HOME",
        "XDG_STATE_HOME",
        "XDG_RUNTIME_DIR",
    ];

    /// The person's shell, then the usual ones: theirs may not know these options.
    #[cfg_attr(test, allow(dead_code))]
    pub(super) fn shells() -> Vec<PathBuf> {
        let own = std::env::var_os("SHELL").map(PathBuf::from);
        let mut shells: Vec<PathBuf> = own.into_iter().collect();
        for usual in ["/bin/zsh", "/bin/bash"].map(PathBuf::from) {
            if !shells.contains(&usual) {
                shells.push(usual);
            }
        }
        shells.retain(|shell| shell.is_absolute() && shell.is_file());
        shells
    }

    pub(super) async fn answer(shells: Vec<PathBuf>) -> Option<Vec<PathBuf>> {
        // A question that was asked runs to its end, also when nobody waits for it any more:
        // it ends the shell.
        let asking = tokio::spawn(async move {
            let deadline = Instant::now() + LIMIT;
            for shell in &shells {
                match ask(shell, deadline).await {
                    Ok(path) => return Some(folders_of(&path)),
                    Err(why) => tracing::info!(target: "lifecycle", shell = %shell.display(), why,
                        "a shell didn't say which PATH the person has"),
                }
            }
            None
        });
        asking.await.ok()?
    }

    async fn ask(shell: &Path, deadline: Instant) -> Result<PathBuf, String> {
        let kept = KEPT
            .iter()
            .filter_map(|name| Some((name, std::env::var_os(name)?)));
        let mut child = Command::new(shell)
            // nvm and fnm write their lines into files that only an interactive shell reads,
            // others into those of a login shell.
            .args(["-l", "-i", "-c", QUESTION])
            .env_clear()
            .envs(kept)
            .env("TERM", "dumb")
            .current_dir(std::env::var_os("HOME").unwrap_or_else(|| "/".into()))
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .process_group(0)
            .spawn()
            .map_err(|error| error.to_string())?;
        let mut stdout = child.stdout.take().expect("piped stdout");
        let mut output = Vec::new();
        let answered = timeout_at(deadline, async {
            // Not up to the end of the output: what the start files left running holds it open.
            loop {
                if let Some(path) = path_in(&output) {
                    return Ok(path);
                }
                if output.len() > OUTPUT_LIMIT {
                    return Err("it prints too much on its start".to_owned());
                }
                match stdout.read_buf(&mut output).await {
                    Ok(0) => return Err("it ended without an answer".to_owned()),
                    Ok(_) => {}
                    Err(error) => return Err(error.to_string()),
                }
            }
        });
        let path = answered
            .await
            .unwrap_or_else(|_| Err("it didn't answer in time".into()));
        // It has nothing more to do, so it ends by itself at once, if at all.
        let end = Instant::now() + Duration::from_millis(500);
        if path.is_err() || timeout_at(end, child.wait()).await.is_err() {
            if let Err(why) = end_group(&mut child).await {
                return Err(why.reason);
            }
        }
        path
    }

    fn path_in(output: &[u8]) -> Option<PathBuf> {
        let text = String::from_utf8_lossy(output);
        let (_, rest) = text.split_once(MARK)?;
        let (path, _) = rest.split_once(MARK)?;
        Some(path.into())
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::{fs, os::unix::fs::symlink};

    struct Home {
        dir: tempfile::TempDir,
        shell: LoginShell,
    }

    impl Home {
        /// A home whose shell runs `body` first and then what it's asked.
        fn new(body: &str) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().canonicalize().unwrap();
            fs::create_dir_all(root.join("versions/v24/bin")).unwrap();
            symlink(root.join("versions/v24"), root.join("this-shell")).unwrap();
            let mut home = Self {
                shell: LoginShell::new(root),
                dir,
            };
            home.shell.shells = Some(vec![home.shell_that("own", body)]);
            home
        }

        fn path(&self, name: &str) -> PathBuf {
            self.dir.path().canonicalize().unwrap().join(name)
        }

        fn shell_that(&self, name: &str, body: &str) -> PathBuf {
            let path = self.path(name);
            let text = format!(
                "#!/bin/sh\ncd '{}'\necho \"$*\" >> asked\n{body}\neval \"$4\"\n",
                self.path("").display()
            );
            thalamus_harness::test_support::write_executable(&path, text.as_bytes()).unwrap();
            path
        }

        fn asked(&self) -> usize {
            let asked = fs::read_to_string(self.path("asked")).unwrap_or_default();
            asked
                .lines()
                .filter(|line| line.starts_with("-l -i -c "))
                .count()
        }
    }

    #[tokio::test]
    async fn a_persons_path_is_read_past_what_their_shell_says_and_leaves_running() {
        let home = Home::new(
            "echo 'Welcome back!'\nsleep 60 &\nexport PATH=\"$PWD/this-shell/bin:relative:/nowhere:/usr/bin:/bin:/usr/bin\"",
        );
        assert!(home.shell.folders().is_empty());
        let folders = home.shell.ask(&[], Ask::Once).await.unwrap();
        // The folder behind the link, and none that isn't there.
        assert_eq!(folders[0], home.path("versions/v24/bin"));
        let usual: Vec<_> = ["/usr/bin", "/bin"]
            .iter()
            .map(|folder| Path::new(folder).canonicalize().unwrap())
            .collect();
        assert!(folders[1..].iter().all(|folder| usual.contains(folder)));
        // Another reader, such as the doctor's, knows them without asking.
        let mut later = LoginShell::new(home.path(""));
        later.shells = Some(vec![]);
        assert_eq!(later.folders(), folders);
        assert_eq!(home.asked(), 1);
    }

    #[tokio::test]
    async fn a_shell_is_asked_again_only_for_a_person_and_not_all_the_time() {
        let home = Home::new("export PATH=\"$PWD/versions/v24/bin\"");
        let folders = home.shell.ask(&[], Ask::Once).await.unwrap();
        for ask in [Ask::Once, Ask::Again] {
            assert!(home.shell.ask(&folders, ask).await.is_none());
        }
        // A caller that still has older ones gets the known ones.
        assert_eq!(home.shell.ask(&[], Ask::Once).await.unwrap(), folders);
        assert_eq!(home.asked(), 1);

        // Only the wait passes at once. A shell is a real program and needs real time.
        tokio::time::pause();
        tokio::time::advance(ASK_AGAIN).await;
        tokio::time::resume();
        fs::create_dir_all(home.path("versions/v26/bin")).unwrap();
        home.shell_that("own", "export PATH=\"$PWD/versions/v26/bin\"");
        assert!(home.shell.ask(&folders, Ask::Once).await.is_none());
        let newer = home.shell.ask(&folders, Ask::Again).await.unwrap();
        assert_eq!(newer, [home.path("versions/v26/bin")]);
        assert_eq!(home.asked(), 2);
    }

    #[tokio::test]
    async fn a_shell_that_doesnt_know_the_options_or_hangs_gives_way() {
        let mut home = Home::new("exit 2");
        let second = home.shell_that("second", "export PATH=\"$PWD/versions/v24/bin\"");
        home.shell.shells.as_mut().unwrap().push(second);
        let folders = home.shell.ask(&[], Ask::Once).await.unwrap();
        assert_eq!(folders, [home.path("versions/v24/bin")]);

        // What a hanging one started ends with it.
        let home = Home::new("sleep 60 &\necho $! > child\nsleep 60");
        assert!(home.shell.ask(&[], Ask::Once).await.is_none());
        let child = fs::read_to_string(home.path("child")).unwrap();
        let pid = rustix::process::Pid::from_raw(child.trim().parse().unwrap()).unwrap();
        for _ in 0..200 {
            if rustix::process::test_kill_process(pid).is_err() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("a started program outlived its shell");
    }
}

#[cfg(all(test, windows))]
mod windows_tests {
    use super::*;

    #[tokio::test]
    async fn the_folders_of_the_registrys_path_are_known_as_they_are_written() {
        let dir = tempfile::tempdir().unwrap();
        let (node, npm) = (dir.path().join("node js"), dir.path().join("npm"));
        std::fs::create_dir(&node).unwrap();
        std::fs::create_dir(&npm).unwrap();
        let path = [&node, &dir.path().join("gone"), &npm, &node];
        let mut shell = LoginShell::new(dir.path().to_owned());
        shell.path = Some(std::env::join_paths(path).unwrap());
        let folders = shell.ask(&[], Ask::Once).await.unwrap();
        assert_eq!(folders, [node, npm]);
        assert!(shell.ask(&folders, Ask::Again).await.is_none(), "too soon");
    }

    #[tokio::test]
    async fn the_registry_has_the_folder_of_windows_itself() {
        let folders = windows::answer(windows::path).await.unwrap();
        let system = PathBuf::from(std::env::var_os("SystemRoot").unwrap()).join("System32");
        let same = |folder: &PathBuf| {
            folder
                .to_string_lossy()
                .trim_end_matches('\\')
                .to_lowercase()
                == system.to_string_lossy().to_lowercase()
        };
        assert!(folders.iter().any(same), "{folders:?}");
    }
}
