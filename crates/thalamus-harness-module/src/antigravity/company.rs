//! The settings a company put on this computer for Antigravity (`admin_settings.json`). The
//! agent reads them when it starts, before its environment and its own settings, so nothing
//! the module gives it can undo them. Checked with 1.6.1: a company's proxy gets even the
//! requests meant for the gateway on this computer, in plain text, and a company's gateway
//! takes the sign-in away that the module uses.

use serde_json::Value;
use std::path::{Path, PathBuf};

pub(crate) fn platform_path() -> PathBuf {
    #[cfg(target_os = "macos")]
    let folder = PathBuf::from("/Library/Application Support/Antigravity");
    #[cfg(target_os = "windows")]
    let folder = std::env::var_os("ProgramData")
        .map_or_else(|| PathBuf::from(r"C:\ProgramData"), PathBuf::from)
        .join("Antigravity");
    #[cfg(not(any(target_os = "macos", target_os = "windows")))]
    let folder = PathBuf::from("/etc/antigravity");
    folder.join("admin_settings.json")
}

/// Refuse settings under which the agent's requests or tools wouldn't go through the module.
pub(crate) fn check(path: &Path) -> Result<(), String> {
    settings(path).map_err(|(what, _)| {
        format!(
            "The company's settings for Antigravity on this computer ({}) {what}, so CortexKit \
             doesn't use Antigravity here.",
            path.display()
        )
    })
}

/// [`check`], naming only what is wrong: the doctor has its own sentence around it.
pub(crate) fn blocking(path: &Path) -> Result<(), (String, Option<String>)> {
    settings(path).map_err(|(what, rule)| {
        (
            format!("the settings {what} ({})", path.display()),
            rule.map(str::to_owned),
        )
    })
}

fn settings(path: &Path) -> Result<(), (&'static str, Option<&'static str>)> {
    let text = match std::fs::read(path) {
        Ok(text) => text,
        Err(error)
            if matches!(
                error.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
            ) =>
        {
            return Ok(());
        }
        Err(_) => return Err(("can't be read", None)),
    };
    // Windows tools like to put a byte order mark in front.
    let text = text.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&text);
    let Ok(settings) = serde_json::from_slice::<Value>(text) else {
        return Err(("aren't valid", None));
    };
    let set = |value: &Value| match value {
        Value::Null => false,
        Value::Object(members) => members.values().any(|member| !member.is_null()),
        _ => true,
    };
    if set(&settings["proxy"]) {
        return Err(("send its requests through a proxy", Some("proxy")));
    }
    if set(&settings["gateway"]) {
        return Err(("decide where its requests go", Some("gateway")));
    }
    let tools = &settings["mcpControls"];
    let allowed = &tools["mcpAllowlist"]["mcpServers"];
    let lists_some = ["local_servers", "remote_servers"].iter().any(|kind| {
        allowed[kind]
            .as_array()
            .is_some_and(|servers| !servers.is_empty())
    });
    if tools["mcpEnabled"] == false || lists_some {
        return Err((
            "don't allow the tools that CortexKit gives it",
            Some("mcpControls"),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn with(text: &str) -> Result<(), String> {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("admin_settings.json");
        std::fs::write(&path, text).unwrap();
        check(&path)
    }

    #[test]
    fn a_companys_settings_that_reroute_antigravity_or_forbid_its_tools_are_refused() {
        for (settings, what) in [
            (
                r#"{"proxy":{"address":"http://proxy.example:8080"}}"#,
                "through a proxy",
            ),
            (
                r#"{"gateway":{"url":"https://models.example"}}"#,
                "decide where",
            ),
            (r#"{"gateway":{"enabled":false}}"#, "decide where"),
            (
                r#"{"mcpControls":{"mcpEnabled":false}}"#,
                "don't allow the tools",
            ),
            (
                r#"{"mcpControls":{"mcpAllowlist":{"mcpServers":{"remote_servers":[{"id":"a"}]}}}}"#,
                "don't allow the tools",
            ),
            ("{", "aren't valid"),
        ] {
            let why = with(settings).unwrap_err();
            assert!(why.contains(what), "{settings}: {why}");
        }
    }

    #[test]
    fn settings_that_leave_requests_and_tools_alone_are_fine() {
        for settings in [
            "{}",
            r#"{"proxy":null,"gateway":{}}"#,
            r#"{"caCertPath":"/etc/ssl/company.pem","browserControls":{"browserEnabled":false}}"#,
            r#"{"mcpControls":{"mcpEnabled":true,"mcpAllowlist":{"mcpServers":{"remote_servers":[]}}}}"#,
            "\u{feff}{}",
        ] {
            assert_eq!(with(settings), Ok(()), "{settings}");
        }
        assert_eq!(check(Path::new("/nowhere/admin_settings.json")), Ok(()));
    }
}
