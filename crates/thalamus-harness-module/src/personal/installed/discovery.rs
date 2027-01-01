use super::{default_model, running, versions};
use crate::{
    harness_discovery::{
        self, DiscoverableHarness, FailureKind, SearchPaths, SearchPlatform, Selection,
        SelectionMode, SelectionRequest,
    },
    harness_install,
    harness_versions::{Harness, Label},
    personal::profiles::App,
    pi_program::find,
    runner::Refusal,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    ffi::OsString,
    path::{Path, PathBuf},
};

const ALLOWED: &[&str] = &[
    "PATH",
    "HOME",
    "USERPROFILE",
    "APPDATA",
    "LOCALAPPDATA",
    "XDG_CONFIG_HOME",
    "XDG_DATA_HOME",
    "XDG_STATE_HOME",
    // The plugin looks for the service there first.
    "XDG_RUNTIME_DIR",
    "OPENCODE_CONFIG_DIR",
    "OPENCODE_DB",
    "OPENCODE_DISABLE_CHANNEL_DB",
    "PI_CODING_AGENT_DIR",
    "PI_CODING_AGENT_SESSION_DIR",
];

#[cfg(windows)]
const STARTUP: &[&str] = &[
    "SystemRoot",
    "TEMP",
    "TMP",
    "ComSpec",
    "PATHEXT",
    "ProgramFiles",
    "WINDIR",
    "USER",
    "USERNAME",
];
#[cfg(not(windows))]
const STARTUP: &[&str] = &["LANG", "LC_ALL", "TMPDIR", "TERM", "SHELL"];

#[derive(Default, Deserialize)]
#[serde(transparent)]
pub(super) struct Env(BTreeMap<String, String>);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Input {
    #[serde(default)]
    env: Env,
}

pub(super) fn invalid_request() -> Refusal {
    Refusal::new(
        "invalid_request",
        "The app settings request is not valid.",
        None,
    )
}

impl Env {
    pub(super) fn validate(&self) -> Result<(), Refusal> {
        if self.0.iter().any(|(key, value)| {
            !(ALLOWED.contains(&key.as_str()) || cfg!(windows) && STARTUP.contains(&key.as_str()))
                || value.contains('\0')
        }) {
            return Err(invalid_request());
        }
        Ok(())
    }

    fn get(&self, key: &str) -> Option<OsString> {
        self.0
            .get(key)
            .map(OsString::from)
            .or_else(|| std::env::var_os(key))
            .filter(|value| !value.is_empty())
    }

    fn absolute(&self, key: &str) -> Option<PathBuf> {
        self.get(key)
            .map(PathBuf::from)
            .filter(|path| path.is_absolute())
    }

    fn home(&self) -> PathBuf {
        self.absolute(if cfg!(windows) { "USERPROFILE" } else { "HOME" })
            .or_else(std::env::home_dir)
            .unwrap_or_default()
    }

    pub(super) fn basics(&self) -> BTreeMap<OsString, OsString> {
        // A Setup terminal can name paths, but it does not pass the module's identity or
        // arbitrary startup hooks to a program that runs in the person's own profile.
        ALLOWED
            .iter()
            .chain(STARTUP)
            .filter_map(|&name| self.get(name).map(|value| (name.into(), value)))
            .collect()
    }

    pub(super) fn search(&self) -> Search {
        Search {
            path: self
                .get("PATH")
                .map(|dirs| std::env::split_paths(&dirs).collect())
                .unwrap_or_default(),
            home: self.home(),
            local_app_data: self.absolute("LOCALAPPDATA"),
            app_data: self.absolute("APPDATA"),
            program_files: self.absolute("ProgramFiles"),
            data_home: self.absolute("XDG_DATA_HOME"),
        }
    }

    /// Where OpenCode keeps the files of its background servers.
    fn opencode_state(&self) -> PathBuf {
        self.absolute("XDG_STATE_HOME")
            .unwrap_or_else(|| self.home().join(".local/state"))
            .join("opencode")
    }

    fn paths(&self, app: App) -> (PathBuf, Option<PathBuf>) {
        let home = self.home();
        match app {
            App::Opencode2 => {
                let config = self.absolute("OPENCODE_CONFIG_DIR").unwrap_or_else(|| {
                    self.absolute("XDG_CONFIG_HOME")
                        .unwrap_or_else(|| home.join(".config"))
                        .join("opencode")
                });
                let store = self
                    .get("OPENCODE_DB")
                    .unwrap_or_else(|| "opencode.db".into());
                let data = self
                    .absolute("XDG_DATA_HOME")
                    .unwrap_or_else(|| home.join(".local/share"))
                    .join("opencode");
                (config, (store != ":memory:").then(|| data.join(store)))
            }
            App::Pi => {
                let config = self
                    .absolute("PI_CODING_AGENT_DIR")
                    .unwrap_or_else(|| home.join(".pi/agent"));
                let store = self
                    .absolute("PI_CODING_AGENT_SESSION_DIR")
                    .unwrap_or_else(|| config.join("sessions"));
                (config, Some(store))
            }
        }
    }
}

pub(super) struct Search {
    path: Vec<PathBuf>,
    home: PathBuf,
    local_app_data: Option<PathBuf>,
    app_data: Option<PathBuf>,
    program_files: Option<PathBuf>,
    data_home: Option<PathBuf>,
}

impl Search {
    pub(super) fn paths(&self) -> SearchPaths<'_> {
        SearchPaths {
            platform: if cfg!(windows) {
                SearchPlatform::Windows
            } else {
                SearchPlatform::Unix
            },
            path_dirs: &self.path,
            home: Some(&self.home),
            local_app_data: self.local_app_data.as_deref(),
            app_data: self.app_data.as_deref(),
            program_files: self.program_files.as_deref(),
            data_home: self.data_home.as_deref(),
            shared_dirs: &[],
            login_dirs: &[],
        }
    }
}

pub(super) struct Program {
    pub path: PathBuf,
    pub version: String,
    pub refusal: Option<&'static str>,
}

pub(super) enum Found {
    Program(Program),
    Missing,
    Failed,
}

pub(super) async fn discover(root: &Path, app: App, env: &Env) -> Found {
    let harness = match app {
        App::Opencode2 => DiscoverableHarness::OpenCode,
        App::Pi => DiscoverableHarness::Pi,
    };
    let search = env.search();
    // A test must not find an app that the machine it runs on happens to have.
    let shared: Vec<PathBuf> = if cfg!(test) {
        Vec::new()
    } else {
        harness_discovery::SHARED_DIRS.map(PathBuf::from).to_vec()
    };
    let paths = SearchPaths {
        shared_dirs: &shared,
        ..search.paths()
    };
    let selected = harness_discovery::select::<(), _>(
        SelectionRequest {
            harness,
            paths,
            data_root: root,
            explicit: None,
            mode: SelectionMode::Status,
        },
        || Ok(None),
        |path| {
            let path = path.to_owned();
            async move {
                match app {
                    App::Opencode2 => {
                        harness_install::reported(Harness::OpenCode, &path, root, None)
                            .await
                            .map_err(Into::into)
                    }
                    App::Pi => find::package(&path).map(|package| package.version),
                }
            }
        },
        |harness, version| {
            harness
                .personal_version_refusal(version)
                .map_or(Label::NotVerifiedYet, |reason| Label::KnownBroken {
                    reason,
                })
        },
    )
    .await;
    match selected {
        Selection::Ready(copy) => Found::Program(Program {
            path: copy.path,
            version: copy.version,
            refusal: None,
        }),
        Selection::Broken(failure) => match (failure.path, failure.kind) {
            (Some(path), FailureKind::KnownBroken { version, .. }) => {
                let refusal = Harness::from(harness).personal_version_refusal(&version);
                Found::Program(Program {
                    path,
                    version,
                    refusal,
                })
            }
            _ => Found::Failed,
        },
        Selection::NotInstalled => Found::Missing,
    }
}

fn entry_file(app: App, config_dir: &Path) -> (PathBuf, &'static str) {
    let (names, key): (&[&str], _) = match app {
        App::Opencode2 => (&["opencode.jsonc", "opencode.json"], "plugins"),
        App::Pi => (&["settings.json"], "packages"),
    };
    let mut existing = None;
    for path in names
        .iter()
        .map(|name| config_dir.join(name))
        .filter(|path| path.is_file())
    {
        if default_model::settings(&path).is_some_and(|value| value.get(key).is_some()) {
            return (path, key);
        }
        existing.get_or_insert(path);
    }
    (existing.unwrap_or_else(|| config_dir.join(names[0])), key)
}

fn not_yours(store: &Path) -> bool {
    match std::fs::metadata(store) {
        Ok(file) => !crate::personal::profiles::owned(store, &file),
        // The setup process can reserve a new store before the app creates it.
        Err(error) => cfg!(windows) && error.kind() != std::io::ErrorKind::NotFound,
    }
}

fn refusal(
    app: App,
    program: &Program,
    store: Option<&Path>,
    wrong_owner: bool,
) -> Option<(&'static str, String)> {
    let name = app.name();
    if let Some(reason) = program.refusal {
        let version = &program.version;
        let message = if reason == "too_old" {
            format!("Update {name} to use its chats with CortexKit. You have {version}.")
        } else {
            format!("{name} {version} is newer than CortexKit supports.")
        };
        Some((reason, message))
    } else if store.is_none() {
        Some((
            "private_store",
            "OpenCode is keeping chats only in memory.".into(),
        ))
    } else if wrong_owner {
        Some((
            "not_yours",
            format!("Another user owns the {name} chat store."),
        ))
    } else {
        None
    }
}

fn row(
    data: &Path,
    app: App,
    program: Program,
    env: &Env,
    running: Option<&running::Snapshot>,
) -> Value {
    let (config_dir, store) = env.paths(app);
    let (file, key) = entry_file(app, &config_dir);
    let refusal = refusal(
        app,
        &program,
        store.as_deref(),
        store.as_deref().is_some_and(not_yours),
    );
    let mut row = json!({
        "harness": app.harness(), "version": program.version, "supported": refusal.is_none(),
        "config_dir": config_dir, "store": store,
        "entry": { "file": file, "key": key, "value": versions::entry(data, app) },
        "running": running.map(|snapshot| snapshot.app(app, &program.path)),
    });
    if let Some(model) = default_model::of(app, &config_dir, store.as_deref()) {
        row["default_model"] = model;
    }
    if let Some((reason, message)) = refusal {
        row["reason"] = json!(reason);
        row["message"] = json!(message);
    }
    row
}

pub(in super::super) async fn apps(data: &Path, params: Value) -> Result<Value, Refusal> {
    let input: Input = serde_json::from_value(if params.is_null() { json!({}) } else { params })
        .map_err(|_| invalid_request())?;
    input.env.validate()?;
    let state = input.env.opencode_state();
    let (opencode, pi, running) = tokio::join!(
        discover(data, App::Opencode2, &input.env),
        discover(data, App::Pi, &input.env),
        running::Snapshot::read(data, &state),
    );
    let apps: Vec<_> = [(App::Opencode2, opencode), (App::Pi, pi)]
        .into_iter()
        .filter_map(|(app, found)| {
            let Found::Program(program) = found else {
                return None;
            };
            Some(row(data, app, program, &input.env, running.as_ref()))
        })
        .collect();
    Ok(json!({"apps": apps}))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[cfg(windows)]
    #[test]
    fn personal_windows_discovery_uses_the_profile_and_passes_only_named_startup_variables() {
        let env: Env = serde_json::from_value(json!({
            "HOME": "D:/other", "USERPROFILE": "C:/Users/Alice",
            "XDG_CONFIG_HOME": "", "XDG_DATA_HOME": "", "OPENCODE_CONFIG_DIR": "",
            "OPENCODE_DB": "opencode.db", "PI_CODING_AGENT_DIR": "", "PI_CODING_AGENT_SESSION_DIR": "",
            "SystemRoot": "C:/Windows", "TEMP": "C:/Temp", "TMP": "C:/Temp",
            "WINDIR": "C:/Windows", "USER": "Alice", "USERNAME": "Alice",
            "ComSpec": "C:/Windows/System32/cmd.exe", "PATHEXT": ".EXE;.CMD",
            "APPDATA": "C:/Users/Alice/AppData/Roaming", "LOCALAPPDATA": "C:/Users/Alice/AppData/Local",
            "ProgramFiles": "C:/Program Files"
        })).unwrap();
        env.validate().unwrap();
        let home = Path::new("C:/Users/Alice");
        assert_eq!(
            env.paths(App::Opencode2),
            (
                home.join(".config/opencode"),
                Some(home.join(".local/share/opencode/opencode.db"))
            )
        );
        assert_eq!(
            env.paths(App::Pi),
            (
                home.join(".pi/agent"),
                Some(home.join(".pi/agent/sessions"))
            )
        );
        let basics = env.basics();
        for key in [
            "SystemRoot",
            "TEMP",
            "TMP",
            "ComSpec",
            "PATHEXT",
            "USERPROFILE",
            "APPDATA",
            "LOCALAPPDATA",
            "ProgramFiles",
            "WINDIR",
            "USER",
            "USERNAME",
        ] {
            assert!(basics.contains_key(std::ffi::OsStr::new(key)), "{key}");
        }
        assert!(!basics.contains_key(std::ffi::OsStr::new("NODE_OPTIONS")));
        let alien: Env =
            serde_json::from_value(json!({"NODE_OPTIONS":"--require unwanted"})).unwrap();
        assert!(alien.validate().is_err());
    }

    #[test]
    fn personal_apps_uses_the_existing_file_with_the_native_key() {
        let config = tempfile::tempdir().unwrap();
        let jsonc = config.path().join("opencode.jsonc");
        let json = config.path().join("opencode.json");
        assert_eq!(
            entry_file(App::Opencode2, config.path()),
            (jsonc.clone(), "plugins")
        );
        fs::write(&jsonc, r#"{"plugin": ["old"]}"#).unwrap();
        fs::write(&json, r#"{"plugins": ["new"]}"#).unwrap();
        assert_eq!(entry_file(App::Opencode2, config.path()), (json, "plugins"));
        fs::write(&jsonc, "{ /* note */ \"plugins\": [], }").unwrap();
        assert_eq!(
            entry_file(App::Opencode2, config.path()),
            (jsonc, "plugins")
        );
        assert_eq!(
            entry_file(App::Pi, config.path()),
            (config.path().join("settings.json"), "packages")
        );
    }

    #[test]
    fn personal_apps_explains_every_refusal_and_returns_null_for_unreadable_processes() {
        let home = tempfile::tempdir().unwrap();
        let env: Env =
            serde_json::from_value(json!({ "HOME": home.path(), "OPENCODE_DB": ":memory:" }))
                .unwrap();
        let store = home.path().join("store");
        for (version, path, wrong_owner, expected) in [
            ("2.6.6", Some(store.as_path()), false, "too_old"),
            ("3.0.0", Some(store.as_path()), false, "too_new"),
            ("2.6.7", None, false, "private_store"),
            ("2.7.0", Some(store.as_path()), true, "not_yours"),
        ] {
            let program = Program {
                path: home.path().join("opencode"),
                version: version.into(),
                refusal: Harness::OpenCode.personal_version_refusal(version),
            };
            let (reason, message) = refusal(App::Opencode2, &program, path, wrong_owner).unwrap();
            assert_eq!(reason, expected);
            assert!(message.contains("OpenCode") && message.ends_with('.'));
            let answer = row(home.path(), App::Opencode2, program, &env, None);
            assert!(answer.get("running").is_some_and(Value::is_null));
        }
        assert_eq!(Harness::Pi.personal_version_refusal("1.6.0"), None);
        assert_eq!(
            Harness::Pi.personal_version_refusal("2.0.0"),
            Some("too_new")
        );
        assert_eq!(
            Harness::Pi.personal_version_refusal("1.5.0"),
            Some("too_old")
        );
    }
}
