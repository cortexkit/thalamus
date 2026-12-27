//! Managed policy is loaded even with `--setting-sources ""` in Claude Code 2.1.318.
//! Refuse settings that would bypass the gateway or disable the host's tools and hooks.

use serde_json::Value;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

#[path = "managed_settings/computer.rs"]
mod computer;

/// Check every place where a policy for Claude Code can stand on this computer. Claude Code
/// takes the first one that has any; each is checked here, because a lower one counts as soon
/// as the higher one goes.
pub(crate) fn check_computer() -> Result<(), String> {
    diagnose_computer().map_err(|(text, _)| text)
}

// Name a rule only when we read the policy and established what it blocks.
type Diagnosis = Result<(), (String, Option<String>)>;

pub(crate) fn diagnose_computer() -> Diagnosis {
    check_places(computer::places())?;
    diagnose(platform_path())
}

fn check_places(places: Vec<computer::Place>) -> Diagnosis {
    for (place, policy) in places {
        let policy = policy.map_err(|why| (format!("{} {why}", place.display()), None))?;
        if let Some(settings) = policy {
            let mut policy = Policy::default();
            policy.take(&settings, &place).map_err(|why| (why, None))?;
            policy.check()?;
        }
    }
    Ok(())
}

pub(crate) fn platform_path() -> &'static Path {
    #[cfg(target_os = "macos")]
    let path = "/Library/Application Support/ClaudeCode/managed-settings.json";
    #[cfg(target_os = "windows")]
    let path = r"C:\Program Files\ClaudeCode\managed-settings.json";
    #[cfg(not(any(target_os = "macos", target_os = "windows")))]
    let path = "/etc/claude-code/managed-settings.json";
    Path::new(path)
}

#[cfg(test)]
pub(crate) fn check(path: &Path) -> Result<(), String> {
    diagnose(path).map_err(|(text, _)| text)
}

pub(crate) fn diagnose(path: &Path) -> Diagnosis {
    let mut policy = Policy::default();
    policy.read(path).map_err(|why| (why, None))?;
    let folder = path.with_file_name("managed-settings.d");
    let entries = match std::fs::read_dir(&folder) {
        Ok(entries) => entries,
        Err(error)
            if matches!(
                error.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
            ) =>
        {
            return policy.check();
        }
        Err(error) => return Err((format!("{} unreadable: {error}", folder.display()), None)),
    };
    let mut documents = Vec::new();
    for entry in entries {
        let entry =
            entry.map_err(|error| (format!("{} unreadable: {error}", folder.display()), None))?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with('.') || !name.ends_with(".json") {
            continue;
        }
        let kind = entry.file_type().map_err(|error| {
            (
                format!("{} unreadable: {error}", entry.path().display()),
                None,
            )
        })?;
        if kind.is_file() || kind.is_symlink() {
            documents.push(entry.path());
        }
    }
    // JavaScript's default sort compares UTF-16 code units, not UTF-8 bytes.
    documents.sort_by_cached_key(|path| {
        path.file_name()
            .unwrap_or_default()
            .to_string_lossy()
            .encode_utf16()
            .collect::<Vec<_>>()
    });
    for document in documents {
        policy.read(&document).map_err(|why| (why, None))?;
    }
    policy.check()
}

// The merged values of the settings our refusals look at, each with the document
// that supplied it. Checking documents separately would reject switches a later
// file clears and lose inherited env entries or permission denials that later files
// omit.
#[derive(Default)]
struct Policy {
    settings: BTreeMap<&'static str, (Value, PathBuf)>,
    env: BTreeMap<String, (String, PathBuf)>,
    denials: Vec<(String, PathBuf)>,
}

impl Policy {
    fn read(&mut self, path: &Path) -> Result<(), String> {
        let bytes = match std::fs::read(path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(format!("{} unreadable: {error}", path.display())),
        };
        if bytes.len() > 2_097_152 {
            return Err(format!("{} unreadable: exceeds 2 MiB", path.display()));
        }
        let bytes = bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&bytes);
        if std::str::from_utf8(bytes).is_ok_and(|text| text.trim().is_empty()) {
            return Ok(());
        }
        let value: Value = serde_json::from_slice(bytes)
            .map_err(|error| format!("{} malformed: {error}", path.display()))?;
        self.take(&value, path)
    }

    fn take(&mut self, value: &Value, path: &Path) -> Result<(), String> {
        let object = value
            .as_object()
            .ok_or_else(|| format!("{} malformed: expected an object", path.display()))?;
        if let Some(env) = object.get("env").and_then(Value::as_object) {
            for (name, value) in env {
                let value = match value {
                    Value::String(text) => text.clone(),
                    Value::Null => String::new(),
                    other => other.to_string(),
                };
                self.env.insert(name.clone(), (value, path.to_owned()));
            }
        }
        if let Some(value @ Value::Bool(_)) = object.get("disableAllHooks") {
            self.set("disableAllHooks", value.clone(), path);
        }
        if let Some(value) = object.get("allowManagedHooksOnly").filter(|v| !v.is_null()) {
            // The managed-policy schema coerces exactly "true"/"false" and
            // substitutes true for any other invalid value. Null sets nothing.
            let restricted = !matches!(value, Value::Bool(false)) && value != "false";
            self.set("allowManagedHooksOnly", Value::Bool(restricted), path);
        }
        if let Some(value) = object
            .get("forceLoginMethod")
            .filter(|value| matches!(value.as_str(), Some("claudeai" | "console" | "gateway")))
        {
            self.set("forceLoginMethod", value.clone(), path);
        }
        for key in ["forceLoginOrgUUID", "allowedProviders"] {
            if let Some(value) = object.get(key) {
                self.set(key, value.clone(), path);
            }
        }
        if let Some(denials) = value.pointer("/permissions/deny").and_then(Value::as_array) {
            for denial in denials.iter().filter_map(Value::as_str) {
                if !self.denials.iter().any(|(prior, _)| prior == denial) {
                    self.denials.push((denial.into(), path.to_owned()));
                }
            }
        }
        Ok(())
    }

    fn set(&mut self, key: &'static str, value: Value, path: &Path) {
        self.settings.insert(key, (value, path.to_owned()));
    }

    fn check(self) -> Diagnosis {
        if let Some((name, document)) = self.diverting() {
            let rule = format!("env.{name}");
            return Err((
                format!("managed setting {rule} in {}", document.display()),
                Some(rule),
            ));
        }
        for (key, (value, document)) in self.settings {
            if matches!(key, "disableAllHooks" | "allowManagedHooksOnly")
                && value != Value::Bool(true)
            {
                continue;
            }
            return Err((
                format!("managed setting {key} in {}", document.display()),
                Some(key.into()),
            ));
        }
        for (denial, document) in self.denials {
            if matches_server(denial.as_bytes(), b"mcp__thalamus", false)
                || matches_server(denial.as_bytes(), b"mcp__thalamus__", true)
            {
                return Err((
                    format!(
                        "managed setting permissions.deny: {denial} in {}",
                        document.display()
                    ),
                    Some("permissions.deny".into()),
                ));
            }
        }
        Ok(())
    }
}

impl Policy {
    /// The variable, if any, by which the policy sends the session's requests past the
    /// module's gateway or its files past the session's folder. Tried on the real Claude Code
    /// 2.1.358: each of these counts before the variables that the module starts it with.
    fn diverting(&self) -> Option<(&str, &Path)> {
        let on = |name: &str| {
            self.env.get(name).is_some_and(|(value, _)| {
                !matches!(
                    value.trim().to_ascii_lowercase().as_str(),
                    "" | "0" | "false" | "no" | "off"
                )
            })
        };
        let proxied = PROXIES
            .iter()
            .any(|name| on(name) || on(&name.to_ascii_lowercase()));
        // The module's own `no_proxy` keeps the requests to this computer off a proxy. The
        // policy's takes its place, and the lower-case name counts before the other, except
        // on Windows, where they are one.
        let exposed = |name: &str| {
            let names_it = self.env.get(name).is_some_and(|(hosts, _)| {
                hosts
                    .split([',', ' '])
                    .any(|host| matches!(host, "127.0.0.1" | "*"))
            });
            self.env.contains_key(name) && proxied && !names_it
        };
        self.env
            .iter()
            .find(|(name, _)| match name.as_str() {
                "ANTHROPIC_BASE_URL" | "ANTHROPIC_API_KEY" => true,
                "ANTHROPIC_UNIX_SOCKET" | "CLAUDE_CONFIG_DIR" => on(name),
                "no_proxy" => exposed(name),
                "NO_PROXY" => cfg!(windows) && exposed(name),
                name => PROVIDERS.contains(&name) && on(name),
            })
            .map(|(name, (_, document))| (name.as_str(), document.as_path()))
    }
}

/// The switches by which Claude Code sends its requests to another provider than Anthropic.
const PROVIDERS: [&str; 8] = [
    "CLAUDE_CODE_USE_ANTHROPIC_AWS",
    "CLAUDE_CODE_USE_ANTHROPIC_GOOGLE_CLOUD",
    "CLAUDE_CODE_USE_BEDROCK",
    "CLAUDE_CODE_USE_FOUNDRY",
    "CLAUDE_CODE_USE_GATEWAY",
    "CLAUDE_CODE_USE_GATEWAY_AUTH",
    "CLAUDE_CODE_USE_MANTLE",
    "CLAUDE_CODE_USE_VERTEX",
];
/// The variables that name a proxy, also in lower case.
const PROXIES: [&str; 3] = ["ALL_PROXY", "HTTPS_PROXY", "HTTP_PROXY"];

// For a tool prefix, any suffix is a possible plan tool. A wildcard denial that can
// reach that prefix must therefore be refused even before the plan is known.
fn matches_server(pattern: &[u8], name: &[u8], tool_prefix: bool) -> bool {
    if name.is_empty() && tool_prefix {
        return true;
    }
    match pattern.split_first() {
        None => name.is_empty(),
        Some((b'*', rest)) => {
            matches_server(rest, name, tool_prefix)
                || (!name.is_empty() && matches_server(pattern, &name[1..], tool_prefix))
        }
        Some((first, rest)) => {
            name.first() == Some(first) && matches_server(rest, &name[1..], tool_prefix)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::path::PathBuf;

    /// A company's policy usually stands in a macOS profile or in the Windows registry.
    #[test]
    fn a_policy_that_the_system_keeps_is_refused_like_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let ours = dir.path().join("somebody");
        std::fs::create_dir(&ours).unwrap();
        let profile = |folder: &Path, settings: &Value| {
            let file = folder.join("com.anthropic.claudecode.plist");
            plist::to_file_binary(file, settings).unwrap();
        };
        let look = |user| {
            check_places(computer::profiles(dir.path(), Some(user))).map_err(|(text, _)| text)
        };
        assert_eq!(look("somebody"), Ok(()));

        profile(dir.path(), &json!({"cleanupPeriodDays": 20}));
        assert_eq!(look("somebody"), Ok(()));
        profile(
            &ours,
            &json!({"env": {"ANTHROPIC_BASE_URL": "https://gateway.example.invalid"}}),
        );
        let refused = look("somebody").unwrap_err();
        assert!(refused.contains("env.ANTHROPIC_BASE_URL"), "{refused}");
        assert!(refused.contains("somebody"), "{refused}");
        assert_eq!(look("another"), Ok(()));

        profile(dir.path(), &json!({"disableAllHooks": true}));
        assert!(look("another").unwrap_err().contains("disableAllHooks"));
        std::fs::write(dir.path().join("com.anthropic.claudecode.plist"), "<plist").unwrap();
        assert!(look("another").unwrap_err().contains("malformed"));
    }

    #[cfg(any(target_os = "macos", windows))]
    #[test]
    #[ignore = "needs a policy with a gateway address in this computer's profile or registry"]
    fn real_policy_that_the_system_keeps_is_found() {
        let refused = check_computer().unwrap_err();
        assert!(refused.contains("env.ANTHROPIC_BASE_URL"), "{refused}");
    }

    #[test]
    fn a_registry_text_is_read_as_the_policy() {
        let at = |text: &str| {
            let place = PathBuf::from(r"HKLM\SOFTWARE\Policies\ClaudeCode\Settings");
            check_places(vec![(place, computer::from_text(text))]).map_err(|(text, _)| text)
        };
        assert_eq!(at(""), Ok(()));
        assert_eq!(at(r#"{"model":"opus"}"#), Ok(()));
        let refused = at(r#"{"forceLoginMethod":"gateway"}"#).unwrap_err();
        assert!(refused.contains("forceLoginMethod") && refused.contains("HKLM"));
        assert!(at("{").unwrap_err().contains("malformed"));
    }

    #[test]
    fn managed_settings_refuses_each_interfering_setting() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("managed-settings.json");
        for (value, setting) in [
            (
                json!({"env":{"ANTHROPIC_BASE_URL":"https://company"}}),
                "env.ANTHROPIC_BASE_URL",
            ),
            (
                json!({"env":{"ANTHROPIC_API_KEY":"company"}}),
                "env.ANTHROPIC_API_KEY",
            ),
            (json!({"disableAllHooks":true}), "disableAllHooks"),
            (json!({"forceLoginMethod":"gateway"}), "forceLoginMethod"),
            (json!({"forceLoginOrgUUID":"org"}), "forceLoginOrgUUID"),
            (
                json!({"allowedProviders":["customEndpoint"]}),
                "allowedProviders",
            ),
        ] {
            std::fs::write(&path, value.to_string()).unwrap();
            assert!(check(&path).unwrap_err().contains(setting));
        }
        for denial in [
            "mcp__*",
            "mcp__thalamus",
            "mcp__thalamus__echo",
            "mcp__tha*",
        ] {
            std::fs::write(&path, json!({"permissions":{"deny":[denial]}}).to_string()).unwrap();
            assert!(check(&path).unwrap_err().contains(denial));
        }
    }

    /// The settings that sent the real Claude Code 2.1.358 past the gateway, and their
    /// harmless neighbours.
    #[test]
    fn managed_settings_that_name_another_provider_or_expose_requests_to_a_proxy_are_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("managed-settings.json");
        let proxy = "http://proxy.example:8080";
        for (env, refused) in [
            (
                json!({"CLAUDE_CODE_USE_BEDROCK":"1"}),
                Some("CLAUDE_CODE_USE_BEDROCK"),
            ),
            (
                json!({"CLAUDE_CODE_USE_VERTEX":true}),
                Some("CLAUDE_CODE_USE_VERTEX"),
            ),
            (
                json!({"CLAUDE_CODE_USE_FOUNDRY":"yes"}),
                Some("CLAUDE_CODE_USE_FOUNDRY"),
            ),
            (
                json!({"CLAUDE_CODE_USE_BEDROCK":"0", "CLAUDE_CODE_USE_VERTEX":null}),
                None,
            ),
            (json!({"CLAUDE_CODE_USE_POWERSHELL_TOOL":"1"}), None),
            (
                json!({"CLAUDE_CONFIG_DIR":"/company"}),
                Some("CLAUDE_CONFIG_DIR"),
            ),
            // The module's own `no_proxy` still counts beside a policy's proxy.
            (json!({"HTTPS_PROXY":proxy, "http_proxy":proxy}), None),
            (
                json!({"HTTPS_PROXY":proxy, "no_proxy":".corp.example"}),
                Some("no_proxy"),
            ),
            (
                json!({"all_proxy":proxy, "no_proxy":"localhost"}),
                Some("no_proxy"),
            ),
            (
                json!({"HTTP_PROXY":proxy, "no_proxy":"localhost, 127.0.0.1"}),
                None,
            ),
            (json!({"HTTP_PROXY":proxy, "no_proxy":"*"}), None),
            (json!({"no_proxy":".corp.example"}), None),
            (
                json!({"HTTP_PROXY":proxy, "NO_PROXY":".corp.example"}),
                cfg!(windows).then_some("NO_PROXY"),
            ),
        ] {
            std::fs::write(&path, json!({"env":env}).to_string()).unwrap();
            match (check(&path), refused) {
                (Ok(()), None) => {}
                (Err(why), Some(name)) => {
                    assert!(why.contains(&format!("env.{name} in")), "{env}: {why}");
                }
                (result, _) => panic!("{env}: {result:?}"),
            }
        }
    }

    #[test]
    fn managed_settings_missing_allowed_malformed_unreadable_and_reread() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("managed-settings.json");
        assert!(check(&path).is_ok());
        std::fs::write(&path, "{").unwrap();
        assert!(check(&path).unwrap_err().contains("malformed"));
        std::fs::write(&path, "[]").unwrap();
        assert!(check(&path).unwrap_err().contains("malformed"));
        std::fs::write(
            &path,
            json!({
                "env":{"ANTHROPIC_AUTH_TOKEN":"company"}, "apiKeyHelper":"helper",
                "disableAllHooks":false, "permissions":{"deny":["mcp__other", "Read"]}
            })
            .to_string(),
        )
        .unwrap();
        assert!(check(&path).is_ok());
        assert!(check(dir.path()).unwrap_err().contains("unreadable"));
    }

    fn document(folder: &Path, name: &str, value: Value) -> PathBuf {
        std::fs::create_dir_all(folder).unwrap();
        let path = folder.join(name);
        std::fs::write(&path, value.to_string()).unwrap();
        path
    }

    #[test]
    fn managed_settings_folder_only_refuses_and_names_document() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("managed-settings.json");
        let document = document(
            &dir.path().join("managed-settings.d"),
            "company.json",
            json!({"env":{"ANTHROPIC_BASE_URL":"https://company"}}),
        );
        let error = check(&path).expect_err("folder policy must refuse the launch");
        assert!(error.contains("env.ANTHROPIC_BASE_URL"), "{error}");
        assert!(error.contains(&document.display().to_string()), "{error}");
    }

    #[test]
    fn managed_settings_later_documents_override_switches_in_both_directions() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("managed-settings.json");
        let folder = dir.path().join("managed-settings.d");
        std::fs::write(&path, r#"{"disableAllHooks":true}"#).unwrap();
        // Create in reverse order so directory enumeration cannot decide precedence.
        let later = document(&folder, "20-later.json", json!({"disableAllHooks":false}));
        let earlier = document(&folder, "10-earlier.json", json!({"disableAllHooks":true}));
        assert!(check(&path).is_ok());
        std::fs::write(&earlier, r#"{"disableAllHooks":false}"#).unwrap();
        std::fs::write(&later, r#"{"disableAllHooks":true}"#).unwrap();
        let error = check(&path).unwrap_err();
        assert!(error.contains("disableAllHooks"), "{error}");
        assert!(error.contains(&later.display().to_string()), "{error}");
    }

    #[test]
    fn managed_settings_filename_order_uses_utf16() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("managed-settings.json");
        let folder = dir.path().join("managed-settings.d");
        document(&folder, "\u{e000}.json", json!({"disableAllHooks":false}));
        document(&folder, "\u{10000}.json", json!({"disableAllHooks":true}));
        // U+10000 begins with a UTF-16 surrogate below U+E000, even though its
        // UTF-8 encoding sorts after U+E000. The harmless document must win.
        assert!(check(&path).is_ok());
    }

    #[test]
    fn managed_settings_omitted_or_skipped_fields_keep_earlier_policy() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("managed-settings.json");
        let folder = dir.path().join("managed-settings.d");
        for value in [
            json!({"env":{"ANTHROPIC_API_KEY":"company"}}),
            json!({"disableAllHooks":true}),
            json!({"permissions":{"deny":["mcp__thalamus__echo"]}}),
        ] {
            std::fs::write(&path, value.to_string()).unwrap();
            document(
                &folder,
                "later.json",
                json!({"env":{"HARMLESS":"yes"}, "disableAllHooks":"false",
                    "permissions":{"deny":["Read"]}}),
            );
            let error = check(&path).unwrap_err();
            assert!(error.contains(&path.display().to_string()), "{error}");
            assert!(!error.contains("later.json"), "{error}");
        }
    }

    #[test]
    fn managed_settings_allow_managed_hooks_only_uses_policy_boolean_rules() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("managed-settings.json");
        for (value, restricts) in [
            (json!(true), true),
            (json!("true"), true),
            (json!(false), false),
            (json!("false"), false),
            (json!(null), false),
            (json!(0), true),
            (json!(1), true),
            (json!("TRUE"), true),
            (json!(""), true),
            (json!([]), true),
            (json!({}), true),
        ] {
            std::fs::write(&path, json!({"allowManagedHooksOnly":value}).to_string()).unwrap();
            let result = check(&path);
            if restricts {
                let error = result.unwrap_err();
                assert!(error.contains("allowManagedHooksOnly"), "{error}");
                assert!(error.contains(&path.display().to_string()), "{error}");
            } else {
                assert!(result.is_ok(), "{value}: {result:?}");
            }
        }
        std::fs::write(&path, r#"{"allowManagedHooksOnly":true}"#).unwrap();
        let later = document(
            &dir.path().join("managed-settings.d"),
            "later.json",
            json!({"allowManagedHooksOnly":false}),
        );
        assert!(check(&path).is_ok());
        std::fs::write(&later, r#"{"allowManagedHooksOnly":null}"#).unwrap();
        assert!(check(&path)
            .unwrap_err()
            .contains(&path.display().to_string()));
        std::fs::write(&path, r#"{"allowManagedHooksOnly":false}"#).unwrap();
        std::fs::write(&later, r#"{"allowManagedHooksOnly":0}"#).unwrap();
        assert!(check(&path)
            .unwrap_err()
            .contains(&later.display().to_string()));
    }

    #[test]
    fn managed_settings_folder_harmless_and_ignored_entries_pass() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("managed-settings.json");
        let folder = dir.path().join("managed-settings.d");
        document(&folder, "company.json", json!({"env":{"HARMLESS":"yes"}}));
        document(
            &folder,
            "hooks.json",
            json!({"allowManagedHooksOnly":false}),
        );
        document(&folder, ".hidden.json", json!({"disableAllHooks":true}));
        document(&folder, "uppercase.JSON", json!({"disableAllHooks":true}));
        document(&folder, "notes.txt", json!({"disableAllHooks":true}));
        document(
            &folder.join("subfolder.json"),
            "nested.json",
            json!({"disableAllHooks":true}),
        );
        assert!(check(&path).is_ok());
        std::fs::write(folder.join("company.json"), "\u{feff}  \n").unwrap();
        assert!(check(&path).is_ok());
    }

    #[test]
    fn managed_settings_malformed_folder_document_names_the_document() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("managed-settings.json");
        let document = document(
            &dir.path().join("managed-settings.d"),
            "broken.json",
            json!({}),
        );
        for text in ["{", "[]", "null"] {
            std::fs::write(&document, text).unwrap();
            let error = check(&path).unwrap_err();
            assert!(error.contains("malformed"), "{error}");
            assert!(error.contains(&document.display().to_string()), "{error}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn managed_settings_symlink_document_and_unreadable_document_or_folder() {
        use std::os::unix::fs::symlink;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("managed-settings.json");
        let folder = dir.path().join("managed-settings.d");
        let target = document(dir.path(), "policy", json!({"disableAllHooks":true}));
        std::fs::create_dir(&folder).unwrap();
        let link = folder.join("linked.json");
        symlink(&target, &link).unwrap();
        let error = check(&path).unwrap_err();
        assert!(error.contains(&link.display().to_string()), "{error}");
        std::fs::remove_file(&link).unwrap();
        // A link to a directory fails a read even when tests run as root; chmod
        // would not reliably make a document unreadable in that environment.
        symlink(dir.path(), &link).unwrap();
        let error = check(&path).unwrap_err();
        assert!(error.contains("unreadable"), "{error}");
        assert!(error.contains(&link.display().to_string()), "{error}");
        std::fs::remove_file(&link).unwrap();
        symlink(dir.path().join("missing"), &link).unwrap();
        assert!(check(&path).is_ok());
        std::fs::remove_file(&link).unwrap();
        std::fs::remove_dir(&folder).unwrap();
        std::fs::write(&folder, "not a directory").unwrap();
        assert!(check(&path).is_ok());
        std::fs::remove_file(&folder).unwrap();
        symlink(&folder, &folder).unwrap();
        let error = check(&path).unwrap_err();
        assert!(error.contains("unreadable"), "{error}");
        assert!(error.contains(&folder.display().to_string()), "{error}");
    }
}
