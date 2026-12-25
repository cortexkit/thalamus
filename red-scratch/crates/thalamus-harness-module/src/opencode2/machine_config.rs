//! The system sources that OpenCode still consults with private, project-free settings.

use serde_json::{json, Value};
use std::{
    fs, io,
    path::{Path, PathBuf},
};

const PRESENT: &str = "machine_opencode_config";
const UNREADABLE: &str = "machine_opencode_config_unreadable";

fn message(detail: &Value) -> Option<String> {
    match (detail["reason"].as_str()?, detail["path"].as_str()) {
        (PRESENT, Some(path)) => Some(format!("Machine-wide OpenCode configuration is present at {path}. Thalamus won't run OpenCode chats while it is present.")),
        (UNREADABLE, Some(path)) => Some(format!("Thalamus couldn't check for machine-wide OpenCode configuration at {path} and won't start an OpenCode server.")),
        (UNREADABLE, None) => Some("Thalamus couldn't locate the machine-wide OpenCode configuration and won't start an OpenCode server.".into()),
        _ => None,
    }
}

pub(crate) fn is_refusal(reply: &Value) -> bool {
    reply["error"] == "host_configuration_invalid"
        && matches!(
            reply["detail"]["reason"].as_str(),
            Some(PRESENT | UNREADABLE)
        )
}

fn detail(reason: &str, path: Option<&Path>) -> Value {
    match path {
        Some(path) => json!({"reason": reason, "path": path.to_string_lossy()}),
        None => json!({"reason": reason}),
    }
}

impl super::Opencode2Host {
    pub(super) fn check_machine_config(&self) -> Result<(), Value> {
        #[cfg(test)]
        let paths = self.seams.machine_config.get();
        #[cfg(not(test))]
        let paths: Option<&Paths> = None;
        let system;
        let paths = match paths {
            Some(paths) => paths,
            None => {
                system = Paths::system()
                    .map_err(|error| self.machine_config_refusal(None, Some(&error)))?;
                &system
            }
        };
        match paths.present() {
            Ok(None) => {
                *self.machine_config_block.lock().unwrap() = None;
                Ok(())
            }
            Ok(Some(path)) => Err(self.machine_config_refusal(Some(path), None)),
            Err((path, error)) => Err(self.machine_config_refusal(Some(path), Some(&error))),
        }
    }

    fn machine_config_refusal(&self, path: Option<&Path>, error: Option<&io::Error>) -> Value {
        let reason = if error.is_none() { PRESENT } else { UNREADABLE };
        let detail = detail(reason, path);
        let message = message(&detail).expect("machine configuration refusal has a message");
        *self.machine_config_block.lock().unwrap() = Some((message.clone(), detail.clone()));
        tracing::warn!(target: "opencode2", server = self.role.holder_id(), reason,
            path = detail["path"].as_str(), error = error.map(tracing::field::display), "{message}");
        self.health_for(Some(match path {
            Some(path) => format!("{reason}: {}", path.display()),
            None => reason.into(),
        }));
        json!({"ok": false, "error": "host_configuration_invalid", "message": message, "detail": detail})
    }
}

#[cfg_attr(test, derive(Clone))]
pub(crate) struct Paths {
    system: PathBuf,
    preferences: Vec<PathBuf>,
}

struct Detected<'a> {
    source: &'a Path,
    entry: PathBuf,
}

impl Paths {
    pub(crate) fn system() -> io::Result<Self> {
        #[cfg(target_os = "macos")]
        let paths = Self {
            system: "/Library/Application Support/opencode".into(),
            preferences: preferences(
                "/Library/Managed Preferences".into(),
                user_name()?.as_deref(),
            ),
        };
        #[cfg(windows)]
        let paths = Self {
            system: system_windows_directory()?,
            preferences: Vec::new(),
        };
        #[cfg(not(any(target_os = "macos", windows)))]
        let paths = Self {
            system: "/etc/opencode".into(),
            preferences: Vec::new(),
        };
        Ok(paths)
    }

    fn present(&self) -> Result<Option<&Path>, (&Path, io::Error)> {
        Ok(self.detect()?.map(|detected| detected.source))
    }

    pub(crate) fn blocking_entry(&self) -> Option<PathBuf> {
        self.detect().ok().flatten().map(|detected| detected.entry)
    }

    fn detect(&self) -> Result<Option<Detected<'_>>, (&Path, io::Error)> {
        for path in &self.preferences {
            match fs::symlink_metadata(path) {
                Ok(_) => {
                    return Ok(Some(Detected {
                        source: path,
                        entry: path.clone(),
                    }))
                }
                Err(error) if missing(&error) => (),
                Err(error) => return Err((path, error)),
            }
        }
        match fs::read_dir(&self.system).and_then(|mut entries| entries.next().transpose()) {
            Ok(Some(entry)) => Ok(Some(Detected {
                source: &self.system,
                entry: entry.path(),
            })),
            Ok(None) => Ok(None),
            Err(error) if missing(&error) => Ok(None),
            Err(error) => Err((&self.system, error)),
        }
    }

    #[cfg(test)]
    pub(crate) fn under(root: &Path) -> Self {
        Self {
            system: root.join("opencode"),
            preferences: preferences(root.join("Managed Preferences"), Some("test-user")),
        }
    }
}

fn missing(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
    )
}

#[cfg(any(test, target_os = "macos"))]
fn preferences(root: PathBuf, user: Option<&str>) -> Vec<PathBuf> {
    const PLIST: &str = "ai.opencode.managed.plist";
    let user = user.filter(|user| !matches!(*user, "" | "." | "..") && !user.contains(['/', '\0']));
    user.into_iter()
        .map(|name| root.join(name).join(PLIST))
        .chain(std::iter::once(root.join(PLIST)))
        .collect()
}

/// OpenCode reads the managed preferences of the effective account from the OS, not of
/// the inherited USER variable.
#[cfg(target_os = "macos")]
fn user_name() -> io::Result<Option<String>> {
    thalamus_harness::os_account::effective_user_name()
}

#[cfg(any(test, windows))]
fn windows_system_path(windows_directory: &str) -> Option<PathBuf> {
    // GetSystemWindowsDirectoryW returns an absolute directory on the system drive.
    // Use its root, not the launcher's ProgramData or the directory's own parent.
    let [drive, b':', b'\\' | b'/', ..] = windows_directory.as_bytes() else {
        return None;
    };
    drive
        .is_ascii_alphabetic()
        .then(|| format!(r"{}:\ProgramData\opencode", char::from(*drive)).into())
}

#[cfg(windows)]
fn system_windows_directory() -> io::Result<PathBuf> {
    let directory = thalamus_harness::os_account::system_windows_directory()?;
    windows_system_path(&directory)
        .ok_or_else(|| io::Error::other("couldn't determine the Windows system drive"))
}

#[cfg(test)]
mod tests;
