use super::{
    profiles::{self, App, Profile},
    scopes::unavailable,
};
use crate::runner::{Refusal, Runner};
use rusqlite::OptionalExtension;
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    fs,
    path::{Path, PathBuf},
    time::Duration,
};
use subc_client_rs::{CallError, CallOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};

#[derive(Clone, Deserialize)]
pub(super) struct Open {
    pub(super) session_id: String,
    pub(super) file: Option<PathBuf>,
    pub(super) parent_file: Option<PathBuf>,
    pub(super) parent: Option<String>,
    /// Whether the app compacts the chat by itself when it gets full. Setup says it, and one can
    /// go out before the chat's first request.
    pub(super) compacts: Option<bool>,
    /// Whether this process of the app opens the chat for the first time.
    #[serde(default)]
    pub(super) first: bool,
}

pub(super) fn unsupported() -> Refusal {
    Refusal::new(
        "personal_app_unsupported",
        "CortexKit cannot use this app's chat store.",
        None,
    )
}

pub(super) fn missing() -> Refusal {
    Refusal::new(
        "personal_chat_missing",
        "CortexKit could not find this chat.",
        None,
    )
}

fn missing_folder() -> Refusal {
    Refusal::new(
        "personal_folder_missing",
        "This chat's folder no longer exists.",
        None,
    )
}

pub(super) fn valid_id(id: &str) -> bool {
    !matches!(id, "" | "." | "..")
        && id.len() <= 128
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
}

pub(super) fn check_managed(managed: &Runner, app: App, id: &str) -> Result<(), Refusal> {
    if managed
        .store
        .holds_native_session(app.harness(), id)
        .map_err(|_| unavailable())?
    {
        return Err(Refusal::new(
            "personal_chat_managed",
            "This chat belongs to a Fonso.",
            None,
        ));
    }
    Ok(())
}

pub(super) fn folder(path: &Path) -> Result<PathBuf, Refusal> {
    if !path.is_absolute() {
        return Err(missing_folder());
    }
    let path = path.canonicalize().map_err(|_| missing_folder())?;
    if path.is_dir() && path.to_str().is_some() {
        Ok(path)
    } else {
        Err(missing_folder())
    }
}

pub(super) fn database_layout(path: &Path) -> Result<(), Refusal> {
    crate::host_db::open_readonly(path)
        .and_then(|db| {
            db.read(|conn| {
                conn.prepare("SELECT id, parent_id FROM session_v2 LIMIT 0")?;
                Ok(())
            })
        })
        .map_err(|_| unsupported())
}

pub(super) fn opencode_parents(
    profile: &Profile,
    request: &Open,
    managed: &Runner,
) -> Result<Vec<String>, Refusal> {
    let db = crate::host_db::open_readonly(&profile.store_path).map_err(|_| unsupported())?;
    let mut previous = request.session_id.as_str();
    let mut parent = request.parent.clone();
    let mut visited = vec![request.session_id.clone()];
    let mut ancestors: Vec<String> = Vec::new();
    loop {
        let native_row = db
            .read(|conn| {
                Ok(conn
                    .query_row(
                        "SELECT parent_id FROM session_v2 WHERE id=?1",
                        [previous],
                        |row| row.get::<_, Option<String>>(0),
                    )
                    .optional()?)
            })
            .map_err(|_| unavailable())?;
        let Some(native_parent) = native_row else {
            return if ancestors.is_empty() {
                Err(missing())
            } else {
                Ok(Vec::new())
            };
        };
        let next = if ancestors.is_empty() {
            parent.take()
        } else {
            native_parent
        };
        let Some(next) = next else { break };
        if !valid_id(&next) {
            return Err(missing());
        }
        check_managed(managed, profile.app, &next)?;
        if ancestors.len() == 8 || visited.contains(&next) {
            return Ok(Vec::new());
        }
        visited.push(next.clone());
        ancestors.push(next);
        previous = ancestors.last().expect("an ancestor was added");
    }
    ancestors.reverse();
    Ok(ancestors)
}

pub(super) fn pi_file(profile: &Profile, request: &Open) -> Result<Option<PathBuf>, Refusal> {
    let Some(path) = request.file.as_ref() else {
        return Ok(None);
    };
    let name = path.file_name().ok_or_else(missing)?;
    let path = path.parent().ok_or_else(missing)?.join(name);
    let canonical = profiles::canonical(&path).map_err(|_| missing())?;
    if !canonical.starts_with(&profile.store_path) || canonical == profile.store_path {
        return Err(missing());
    }
    match fs::symlink_metadata(&path) {
        Ok(metadata)
            if crate::private_fs::regular(&metadata) && profiles::owned(&path, &metadata) =>
        {
            let header =
                thalamus_harness_pi::session_file::read_header(&canonical).ok_or_else(missing)?;
            if header["id"] != request.session_id {
                return Err(missing());
            }
        }
        Ok(_) => return Err(missing()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
        Err(_) => return Err(missing()),
    }
    Ok(Some(canonical))
}

pub(super) async fn project(
    connection_file: &Path,
    catalog: &Value,
    path: &Path,
) -> Result<Option<String>, Refusal> {
    // Agents and Projects uses its reserved module id on the management surface.
    let entorhinal = catalog["modules"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|module| module["module_id"] == "entorhinal");
    if !entorhinal {
        return Ok(None);
    }
    let options = CallOptions {
        timeout: Duration::from_secs(2),
        ..Default::default()
    };
    let consumer = SubcConsumer::connect(connection_file, Default::default())
        .await
        .map_err(|_| unavailable())?;
    let answer = consumer
        .call(
            RouteTarget::ManagementSurface {
                module_id: "entorhinal".into(),
            },
            BindIdentity::new(crate::MODULE_ID, ""),
            json!({"method":"project.ensure_unmanaged","params":{"path":path}})
                .to_string()
                .into_bytes(),
            options,
        )
        .await;
    let value: Value = match answer {
        Ok(body) => serde_json::from_slice(&body).map_err(|_| unavailable())?,
        Err(CallError::Module(body)) => return project_refusal(&body.code),
        Err(_) => return Err(unavailable()),
    };
    if let Some(code) = value["error"]["code"]
        .as_str()
        .or_else(|| value["code"].as_str())
    {
        return project_refusal(code);
    }
    value["result"]["project_id"]
        .as_str()
        .map(|id| Some(id.to_owned()))
        .ok_or_else(unavailable)
}

fn project_refusal(code: &str) -> Result<Option<String>, Refusal> {
    match code {
        "unmanaged_folder_excluded" => Ok(None),
        "root_not_found" => Err(missing_folder()),
        _ => Err(unavailable()),
    }
}
