//! Split a legacy combined config without losing the previous build's rollback input.

use std::{fs, io, io::Write, path::Path};

use serde_json::{json, Map, Value};

use super::Deployment;
use crate::settings::{self, pointer, FileProblem, Problem, Settings};

pub(crate) const BACKUP_NAME: &str = "config.json.pre-settings";

pub(crate) fn convert(root: &Path, deployment: &Path, user: &Path) -> Result<(), FileProblem> {
    convert_between_writes(deployment, &root.join(BACKUP_NAME), user, |_| Ok(())).inspect_err(
        |error| {
            tracing::warn!(target: "settings", pointer = ?error.problem.pointer, action = "stopped",
                reason = error.problem.reason);
        },
    )
}

pub(super) fn preview(
    deployment: &Path,
    user: &Path,
) -> Result<(Deployment, Settings), FileProblem> {
    let Some(bytes) = read_if_present(deployment)? else {
        return Ok((Deployment::default(), settings::read(user)?));
    };
    let parse =
        |bytes: &[u8]| Deployment::parse(bytes).map_err(|p| FileProblem::new(deployment, p));
    match legacy_plan(deployment, &bytes)? {
        Some(plan) => {
            let (settings, _) = select_user(user, &document(&plan.user))?;
            Ok((parse(document(&plan.deployment).as_bytes())?, settings))
        }
        None => Ok((parse(&bytes)?, settings::read(user)?)),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WriteBoundary {
    BeforeBackup,
    AfterBackup,
    BeforeUser,
    AfterUser,
    BeforeDeployment,
    AfterDeployment,
}

fn convert_between_writes(
    deployment: &Path,
    backup: &Path,
    user: &Path,
    mut boundary: impl FnMut(WriteBoundary) -> Result<(), FileProblem>,
) -> Result<(), FileProblem> {
    let Some(old) = read_if_present(deployment)? else {
        return Ok(());
    };
    let Some(plan) = legacy_plan(deployment, &old)? else {
        return Ok(());
    };
    let new = document(&plan.deployment);
    let user_text = document(&plan.user);
    let (_, existing) = select_user(user, &user_text)?;

    let saved = read_if_present(backup)?;
    if existing.is_none() && saved.as_ref().is_some_and(|saved| saved != &old) {
        return Err(failure(backup, "backup differs from legacy config"));
    }
    if saved.as_deref() != Some(old.as_slice()) {
        // After a rollback, the legacy deployment file can name different plugin folders.
        // Save the file this start found so the next rollback restores the right deployment.
        boundary(WriteBoundary::BeforeBackup)?;
        publish(
            backup,
            &old,
            saved.as_deref().map_or(Publish::Create, Publish::Replace),
        )?;
        boundary(WriteBoundary::AfterBackup)?;
    }
    if existing.is_none() {
        boundary(WriteBoundary::BeforeUser)?;
        publish(user, user_text.as_bytes(), Publish::Create)?;
        boundary(WriteBoundary::AfterUser)?;
    }

    boundary(WriteBoundary::BeforeDeployment)?;
    publish(deployment, new.as_bytes(), Publish::Replace(&old))?;
    boundary(WriteBoundary::AfterDeployment)?;
    if existing.is_some_and(|bytes| bytes != user_text.as_bytes()) {
        for at in plan.superseded {
            tracing::info!(target: "settings", pointer = %at, action = "superseded",
                reason = "using existing user settings instead of the legacy value");
        }
    }
    Ok(())
}

fn document(value: &Value) -> String {
    // Plain JSON is a JSONC document too, and requires no merge or comment preservation
    // when creating a new file. An existing user document is never rewritten.
    let mut text = serde_json::to_string_pretty(value).expect("JSON Value is serializable");
    text.push('\n');
    text
}

fn select_user(path: &Path, generated: &str) -> Result<(Settings, Option<Vec<u8>>), FileProblem> {
    if !path.is_absolute() {
        return Err(failure(path, "user settings path must be absolute"));
    }
    let existing = read_if_present(path)?;
    let text = match &existing {
        Some(bytes) => {
            std::str::from_utf8(bytes).map_err(|_| failure(path, "invalid UTF-8 settings"))?
        }
        None => generated,
    };
    let settings = settings::parse(text).map_err(|problem| FileProblem::new(path, problem))?;
    Ok((settings, existing))
}

fn failure(path: &Path, reason: &'static str) -> FileProblem {
    FileProblem::new(path, Problem::new("", reason))
}

fn read_if_present(path: &Path) -> Result<Option<Vec<u8>>, FileProblem> {
    match fs::read(path) {
        Ok(bytes) => Ok(Some(bytes)),
        // A dangling symlink is not an empty slot for a new file.
        Err(error)
            if error.kind() == io::ErrorKind::NotFound
                && fs::symlink_metadata(path)
                    .is_err_and(|e| e.kind() == io::ErrorKind::NotFound) =>
        {
            Ok(None)
        }
        Err(_) => Err(failure(path, "cannot read during settings conversion")),
    }
}

enum Publish<'a> {
    Create,
    Replace(&'a [u8]),
}

fn publish(path: &Path, bytes: &[u8], how: Publish<'_>) -> Result<(), FileProblem> {
    let dir = path
        .parent()
        .filter(|dir| !dir.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(dir).map_err(|_| failure(path, "cannot create conversion directory"))?;
    // tempfile uses exclusive creation and owner-only permissions on Unix. Publishing
    // from the same directory avoids crossing filesystems and exposing partial writes.
    let mut temp = tempfile::NamedTempFile::new_in(dir)
        .map_err(|_| failure(path, "cannot stage conversion file"))?;
    temp.write_all(bytes)
        .and_then(|()| temp.as_file().sync_all())
        .map_err(|_| failure(path, "cannot write conversion file"))?;
    match how {
        Publish::Create => temp.persist_noclobber(path).map_err(|error| {
            let reason = if error.error.kind() == io::ErrorKind::AlreadyExists {
                "file appeared during settings conversion"
            } else {
                "cannot publish new conversion file"
            };
            failure(path, reason)
        })?,
        Publish::Replace(expected) => {
            if read_if_present(path)?.as_deref() != Some(expected) {
                return Err(failure(path, "file changed during settings conversion"));
            }
            temp.persist(path)
                .map_err(|_| failure(path, "cannot replace conversion file"))?
        }
    };
    #[cfg(unix)]
    fs::File::open(dir)
        .and_then(|folder| folder.sync_all())
        .map_err(|_| failure(path, "cannot sync conversion directory"))?;
    Ok(())
}

struct Plan {
    deployment: Value,
    user: Value,
    superseded: Vec<String>,
}

fn legacy_plan(path: &Path, bytes: &[u8]) -> Result<Option<Plan>, FileProblem> {
    let config: Value =
        serde_json::from_slice(bytes).map_err(|_| failure(path, "invalid legacy config JSON"))?;
    if config.get("format").and_then(Value::as_u64) == Some(2) {
        return Ok(None);
    }
    plan(config)
        .map(Some)
        .map_err(|problem| FileProblem::new(path, problem))
}

fn plan(mut deployment: Value) -> Result<Plan, Problem> {
    let config = object(
        &mut deployment,
        "",
        &[
            "format",
            "carry_containment",
            "payer",
            "opencode2",
            "pi",
            "claude_code",
            "vault_relay",
            "agent_streams",
        ],
    )?;
    let mut superseded = Vec::new();
    let carry = take(
        config,
        "carry_containment",
        "/carry_containment",
        &mut superseded,
    );
    let payer = match config.remove("payer") {
        Some(mut payer) if !payer.is_null() => take(
            object(&mut payer, "/payer", &["declare"])?,
            "declare",
            "/payer/declare",
            &mut superseded,
        ),
        _ => None,
    };
    for name in ["vault_relay", "agent_streams"] {
        if let Some(mut retired) = config.remove(name).filter(|v| !v.is_null()) {
            let at = pointer("", name);
            let retired = object(&mut retired, &at, &["enabled"])?;
            if retired
                .get("enabled")
                .is_some_and(|value| !value.is_boolean())
            {
                return Err(Problem::new(pointer(&at, "enabled"), "expected a boolean"));
            }
        }
    }

    // Legacy readers treated null host sections like missing ones. A format-2 host
    // section must be an object, so only the installed hosts stay in deployment.
    config.retain(|name, value| {
        !matches!(name.as_str(), "opencode2" | "pi" | "claude_code") || !value.is_null()
    });
    let opencode2 = opencode_settings(config.get_mut("opencode2"), &mut superseded)?;
    let pi = pi_settings(config.get_mut("pi"), &mut superseded)?;
    let claude_code = claude_settings(config.get_mut("claude_code"), &mut superseded)?;
    config.insert("format".into(), json!(2));
    Ok(Plan {
        deployment,
        user: json!({
            "carry_containment": carry.filter(|v| !v.is_null()).unwrap_or(Value::Bool(false)),
            "payer": { "declare": payer_declarations(payer) },
            "opencode2": opencode2,
            "pi": pi,
            "claude_code": claude_code,
        }),
        superseded,
    })
}

fn object<'a>(
    value: &'a mut Value,
    at: &str,
    known: &[&str],
) -> Result<&'a mut Map<String, Value>, Problem> {
    let object = value
        .as_object_mut()
        .ok_or_else(|| Problem::new(at, "expected an object"))?;
    if let Some(unknown) = object.keys().find(|key| !known.contains(&key.as_str())) {
        return Err(Problem::new(
            pointer(at, unknown),
            "unknown legacy config field",
        ));
    }
    Ok(object)
}

fn take(
    fields: &mut Map<String, Value>,
    key: &str,
    at: &'static str,
    superseded: &mut Vec<String>,
) -> Option<Value> {
    let value = fields.remove(key)?;
    superseded.push(at.into());
    Some(value)
}

fn payer_declarations(payer: Option<Value>) -> Value {
    match payer {
        None | Some(Value::Null) => json!(["claude_code"]),
        Some(Value::Array(declarations)) => {
            let mut mapped = Vec::new();
            for mut value in declarations {
                if value == "claude-code" {
                    value = Value::String("claude_code".into());
                }
                if !mapped.contains(&value) {
                    mapped.push(value);
                }
            }
            Value::Array(mapped)
        }
        Some(invalid) => invalid,
    }
}

fn opencode_settings(
    config: Option<&mut Value>,
    superseded: &mut Vec<String>,
) -> Result<Value, Problem> {
    let mut user = json!({"enabled": config.is_some()});
    if let Some(config) = config {
        let host = object(
            config,
            "/opencode2",
            &[
                "executable",
                "plugin",
                "loader",
                "providers",
                "hosts",
                "fork_tools",
                "drain_max_minutes",
            ],
        )?;
        for (key, at) in [
            ("fork_tools", "/opencode2/fork_tools"),
            ("drain_max_minutes", "/opencode2/drain_max_minutes"),
        ] {
            if let Some(value) = take(host, key, at, superseded) {
                user[key] = if key == "drain_max_minutes" {
                    legacy_drain(value)
                } else {
                    value
                };
            }
        }
        if let Some(providers) = host.get_mut("providers") {
            let providers = providers
                .as_object_mut()
                .ok_or_else(|| Problem::new("/opencode2/providers", "expected an object"))?;
            if let Some(list) = take(
                providers,
                "enabled_providers",
                "/opencode2/providers/enabled_providers",
                superseded,
            ) {
                user["enabled_providers"] = list;
            }
            if providers.is_empty() {
                host.remove("providers");
            }
        }
        if let Some(hosts) = host.get_mut("hosts") {
            let hosts = object(
                hosts,
                "/opencode2/hosts",
                &["plugins", "env", "auth", "logins", "cache_policy"],
            )?;
            if hosts
                .remove("auth")
                .is_some_and(|auth| !auth.as_object().is_some_and(Map::is_empty))
            {
                return Err(Problem::new(
                    "/opencode2/hosts/auth",
                    "legacy auth must be an empty object",
                ));
            }
            if let Some(logins) = hosts.get_mut("logins") {
                let at = "/opencode2/hosts/logins";
                let logins = logins
                    .as_array_mut()
                    .ok_or_else(|| Problem::new(at, "expected a list"))?;
                for (index, login) in logins.iter_mut().enumerate() {
                    object(
                        login,
                        &format!("{at}/{index}"),
                        &["provider", "method", "plugin"],
                    )?;
                }
            }
            move_user_env(hosts, "/opencode2/hosts/env", &mut user, superseded)?;
        }
    }
    Ok(user)
}

fn pi_settings(config: Option<&mut Value>, superseded: &mut Vec<String>) -> Result<Value, Problem> {
    let mut user = json!({"enabled": config.is_some()});
    if let Some(config) = config {
        let host = object(
            config,
            "/pi",
            &["hosted_heads", "fork_tools", "drain_max_minutes"],
        )?;
        if let Some(fork) = take(host, "fork_tools", "/pi/fork_tools", superseded) {
            user["fork_tools"] = fork;
        }
        if let Some(drain) = take(
            host,
            "drain_max_minutes",
            "/pi/drain_max_minutes",
            superseded,
        ) {
            user["drain_max_minutes"] = legacy_drain(drain);
        }
        if let Some(heads) = host.get_mut("hosted_heads").filter(|v| !v.is_null()) {
            let heads = object(
                heads,
                "/pi/hosted_heads",
                &["pi", "node", "loader", "env", "cache_policy"],
            )?;
            move_user_env(heads, "/pi/hosted_heads/env", &mut user, superseded)?;
        }
    }
    Ok(user)
}

fn legacy_drain(value: Value) -> Value {
    if value.is_null() {
        json!(10)
    } else {
        value
    }
}

fn claude_settings(
    config: Option<&mut Value>,
    superseded: &mut Vec<String>,
) -> Result<Value, Problem> {
    let mut user = json!({"enabled": config.is_some()});
    if let Some(config) = config {
        let host = object(
            config,
            "/claude_code",
            &["executable", "plugin", "version", "fork_tools"],
        )?;
        if let Some(fork) = take(host, "fork_tools", "/claude_code/fork_tools", superseded) {
            user["fork_tools"] = fork;
        }
    }
    Ok(user)
}

const REMOVED_VAULT_ENV: &[&str] = &[
    "CLAUSTRUM_SUBC_CONNECTION",
    "OPENCODE_ANTHROPIC_AUTH_CLAUSTRUM_CONNECTION_FILE",
    "OPENCODE_ANTHROPIC_AUTH_CLAUSTRUM_ENROLLMENT_FILE",
];

// The deployment script sets these paths alongside the sign-in plugins that use them.
// Retired direct-vault names are removed even if the deployment script used to set them.
const CARD_STATE_ENV: &[&str] = &[
    "OPENCODE_ANTIGRAVITY_AUTH_VAULT_DIR",
    "OPENCODE_OPENAI_AUTH_FILE",
    "OPENCODE_OPENAI_AUTH_STATE_FILE",
    "OPENCODE_CLAUSTRUM_AUTH_STATE_DIR",
    "OPENCODE_ANTHROPIC_AUTH_CLAUSTRUM_ENROLLMENT_FILE",
];

fn move_user_env(
    host: &mut Map<String, Value>,
    at: &str,
    user: &mut Value,
    superseded: &mut Vec<String>,
) -> Result<(), Problem> {
    if let Some(env) = host.get_mut("env") {
        let env = env
            .as_object_mut()
            .ok_or_else(|| Problem::new(at, "expected an object"))?;
        let mut user_env = Map::new();
        for (name, value) in std::mem::take(env) {
            if REMOVED_VAULT_ENV.contains(&name.as_str()) {
                continue;
            }
            if CARD_STATE_ENV.contains(&name.as_str()) {
                env.insert(name, value);
            } else {
                superseded.push(pointer(at, &name));
                user_env.insert(name, value);
            }
        }
        if !user_env.is_empty() {
            user["env"] = Value::Object(user_env);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
