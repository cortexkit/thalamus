//! The policies for Claude Code that the system keeps itself, beside the file: a configuration
//! profile on macOS, and on Windows a registry value for the computer and one for the user. A
//! company usually sets them, not the file.

use serde_json::Value;
use std::path::PathBuf;

/// One place of a policy, and what stands there. `None` is an empty place.
pub(super) type Place = (PathBuf, Result<Option<Value>, String>);

#[cfg(target_os = "macos")]
pub(super) fn places() -> Vec<Place> {
    let root = std::path::Path::new("/Library/Managed Preferences");
    let user = thalamus_harness::os_account::effective_user_name();
    let mut places = profiles(root, user.as_ref().ok().and_then(Option::as_deref));
    if let Err(error) = user {
        places.push((
            root.to_owned(),
            Err(format!("this account's name is unknown: {error}")),
        ));
    }
    places
}

#[cfg(windows)]
pub(super) fn places() -> Vec<Place> {
    use thalamus_harness::registry::{text, Hive};
    const KEY: &str = r"SOFTWARE\Policies\ClaudeCode";
    [Hive::Computer, Hive::User]
        .map(|hive| {
            let place = format!(r"{}\{KEY}\Settings", hive.name());
            let policy = text(hive, KEY, "Settings")
                .map_err(|error| format!("unreadable: {error}"))
                .and_then(|text| text.map_or(Ok(None), |text| from_text(&text)));
            (place.into(), policy)
        })
        .into()
}

#[cfg(not(any(target_os = "macos", windows)))]
pub(super) fn places() -> Vec<Place> {
    Vec::new()
}

#[cfg(any(test, windows))]
pub(super) fn from_text(text: &str) -> Result<Option<Value>, String> {
    if text.trim().is_empty() {
        return Ok(None);
    }
    serde_json::from_str(text)
        .map(Some)
        .map_err(|error| format!("malformed: {error}"))
}

/// The profile of the account `user` and the one for every account, below `root`.
#[cfg(any(test, target_os = "macos"))]
pub(super) fn profiles(root: &std::path::Path, user: Option<&str>) -> Vec<Place> {
    const PROFILE: &str = "com.anthropic.claudecode.plist";
    user.map(|user| root.join(user).join(PROFILE))
        .into_iter()
        .chain(std::iter::once(root.join(PROFILE)))
        .map(|path| {
            let policy = profile(&path);
            (path, policy)
        })
        .collect()
}

#[cfg(any(test, target_os = "macos"))]
fn profile(path: &std::path::Path) -> Result<Option<Value>, String> {
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(format!("unreadable: {error}")),
    };
    plist::from_bytes(&bytes)
        .map(Some)
        .map_err(|error| format!("malformed: {error}"))
}
