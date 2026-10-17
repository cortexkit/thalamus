//! A controlled scratch workspace, not an isolation promise for arbitrary projects.
use crate::Result;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

pub const TOKEN_ENV: &str = "THALAMUS_CODEX_DUMMY_TOKEN";
pub const DUMMY_TOKEN: &str = "dummy-not-a-user-credential";
/// Directories `create` makes under the private root, each owner-only.
const PRIVATE_DIRS: [&str; 6] = [
    "home",
    "codex",
    "workspace",
    "xdg-config",
    "xdg-data",
    "tmp",
];

#[derive(Debug)]
pub struct SealedConfig {
    root: PathBuf,
    text: String,
    layer: Value,
    provider_url: String,
}

impl SealedConfig {
    /// `root` must not exist. No user home, profile, auth, or project is copied.
    /// The only supported provider in this slice is a configured loopback HTTP URL.
    pub fn create(root: &Path, provider_url: &str) -> Result<Self> {
        validate_url(provider_url)?;
        fs::create_dir(root).map_err(|e| e.to_string())?;
        private_permissions(root)?;
        let root = fs::canonicalize(root).map_err(|e| e.to_string())?;
        for dir in PRIVATE_DIRS {
            let dir = root.join(dir);
            fs::create_dir(&dir).map_err(|e| e.to_string())?;
            private_permissions(&dir)?;
        }
        let config = Self::pinned(root, provider_url);
        fs::write(config.home().join("config.toml"), &config.text).map_err(|e| e.to_string())?;
        private_file_permissions(&config.home().join("config.toml"))?;
        config.audit_files()?;
        Ok(config)
    }

    /// Reopen a root that `create` made, so a new app-server can resume a thread whose
    /// rollout lives in it. The root must not be a symlink; it and every private directory
    /// must be owned by this user with no group or other access; the config file must be
    /// owner-only and hold exactly the bytes `create` writes for `provider_url`. The same
    /// ambient-source checks as `create` then run, and `Host::launch` reruns the
    /// effective-layer audit before any thread is resumed.
    pub fn open_existing(root: &Path, provider_url: &str) -> Result<Self> {
        validate_url(provider_url)?;
        if fs::symlink_metadata(root)
            .map_err(|e| e.to_string())?
            .file_type()
            .is_symlink()
        {
            return Err("private root is a symlink".into());
        }
        let root = fs::canonicalize(root).map_err(|e| e.to_string())?;
        for dir in std::iter::once(root.clone()).chain(PRIVATE_DIRS.iter().map(|d| root.join(d))) {
            owned_directory(&dir)?;
        }
        let config = Self::pinned(root, provider_url);
        owned_private_file(&config.home().join("config.toml"))?;
        config.audit_files()?;
        Ok(config)
    }

    /// The pinned config for `provider_url` under `root`; writes nothing.
    fn pinned(root: PathBuf, provider_url: &str) -> Self {
        let text = format!(
            r#"model = "gpt-5.4"
model_provider = "thalamus"
approval_policy = "never"
sandbox_mode = "read-only"
project_doc_max_bytes = 0
developer_instructions = "Private offline harness session."
check_for_update_on_startup = false
cli_auth_credentials_store = "file"
web_search = "disabled"
[analytics]
enabled = false
[feedback]
enabled = false
[features]
plugins = false
hooks = false
plugin_hooks = false
shell_tool = false
[skills]
include_instructions = false
[skills.bundled]
enabled = false
[model_providers.thalamus]
name = "Thalamus configured Responses endpoint"
base_url = "{provider_url}"
wire_api = "responses"
env_key = "{TOKEN_ENV}"
supports_websockets = false
requires_openai_auth = false
request_max_retries = 0
stream_max_retries = 0
"#
        );
        let layer = json!({
            "model":"gpt-5.4", "model_provider":"thalamus", "approval_policy":"never", "sandbox_mode":"read-only",
            "project_doc_max_bytes":0, "developer_instructions":"Private offline harness session.",
            "check_for_update_on_startup":false,"cli_auth_credentials_store":"file","web_search":"disabled",
            "analytics":{"enabled":false},"feedback":{"enabled":false},
            "features":{"plugins":false,"hooks":false,"plugin_hooks":false,"shell_tool":false},
            "skills":{"include_instructions":false,"bundled":{"enabled":false}},
            "model_providers":{"thalamus":{"name":"Thalamus configured Responses endpoint","base_url":provider_url,
                "wire_api":"responses","env_key":TOKEN_ENV,"supports_websockets":false,"requires_openai_auth":false,
                "request_max_retries":0,"stream_max_retries":0}}
        });
        Self {
            root,
            text,
            layer,
            provider_url: provider_url.into(),
        }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }
    pub fn home(&self) -> PathBuf {
        self.root.join("codex")
    }
    pub fn workspace(&self) -> PathBuf {
        self.root.join("workspace")
    }
    pub fn text(&self) -> &str {
        &self.text
    }
    pub fn environment(&self) -> BTreeMap<String, String> {
        BTreeMap::from([
            ("PATH".into(), "/usr/bin:/bin:/usr/sbin:/sbin".into()),
            ("HOME".into(), self.root.join("home").display().to_string()),
            ("CODEX_HOME".into(), self.home().display().to_string()),
            (
                "XDG_CONFIG_HOME".into(),
                self.root.join("xdg-config").display().to_string(),
            ),
            (
                "XDG_DATA_HOME".into(),
                self.root.join("xdg-data").display().to_string(),
            ),
            ("TMPDIR".into(), self.root.join("tmp").display().to_string()),
            (TOKEN_ENV.into(), DUMMY_TOKEN.into()),
            ("NO_PROXY".into(), "127.0.0.1,localhost".into()),
        ])
    }

    pub fn audit_files(&self) -> Result<()> {
        for source in [
            "/etc/codex/rules",
            "/etc/codex/requirements.toml",
            "/etc/codex/managed_config.toml",
        ] {
            absent(Path::new(source))?;
        }
        for dir in [
            self.root.clone(),
            self.home(),
            self.workspace(),
            self.root.join("home"),
            self.root.join("xdg-config"),
            self.root.join("xdg-data"),
        ] {
            owned_directory(&dir)?;
        }
        let config = self.home().join("config.toml");
        if fs::symlink_metadata(&config)
            .map_err(|e| e.to_string())?
            .file_type()
            .is_symlink()
            || fs::read_to_string(&config).map_err(|e| e.to_string())? != self.text
        {
            return Err("private config was replaced or modified".into());
        }
        for base in [
            self.home(),
            self.root.join("home"),
            self.root.join("xdg-config"),
            self.root.join("xdg-data"),
        ] {
            for name in [
                "AGENTS.md",
                "AGENTS.override.md",
                "auth.json",
                "skills",
                ".agents",
                "plugins",
                "rules",
                "hooks.json",
                ".codex",
            ] {
                absent(&base.join(name))?;
            }
        }
        // Project loaders walk ancestors independently of project_doc_max_bytes.
        // Refuse those sources rather than pretending hidden skill instructions
        // disabled discovery. Call before each handoff as well as before spawn.
        for dir in self.workspace().ancestors() {
            for name in ["AGENTS.md", "AGENTS.override.md", ".agents", ".codex"] {
                absent(&dir.join(name))?;
            }
        }
        Ok(())
    }

    /// Audit config/read(includeLayers=true) and skills/list(forceReload=true).
    /// Empty system layers are measured defaults; nonempty system/managed policy,
    /// profiles and project layers are never overridable evidence of isolation.
    pub fn audit_effective(&self, config: &Value, skills: &Value) -> Result<()> {
        self.audit_files()?;
        let layers = config
            .get("layers")
            .and_then(Value::as_array)
            .ok_or("config/read omitted layers")?;
        let mut saw_private = false;
        for layer in layers {
            let name = layer.get("name").ok_or("layer without name")?;
            let contents = layer
                .get("config")
                .and_then(Value::as_object)
                .ok_or("layer without config")?;
            match name
                .get("type")
                .and_then(Value::as_str)
                .ok_or("unknown layer type")?
            {
                "user"
                    if name.get("file").and_then(Value::as_str)
                        == self.home().join("config.toml").to_str()
                        && name.get("profile").is_none_or(Value::is_null)
                        && layer["config"] == self.layer
                        && !saw_private =>
                {
                    saw_private = true;
                }
                "system" if contents.is_empty() => {}
                "sessionFlags" if contents.is_empty() => {}
                other => return Err(format!("unexpected effective config layer: {other}")),
            }
        }
        if !saw_private {
            return Err("private user config layer missing".into());
        }
        let effective = config.get("config").ok_or("missing effective config")?;
        for key in ["mcp_servers", "plugins", "profiles", "marketplaces"] {
            if effective
                .get(key)
                .and_then(Value::as_object)
                .is_none_or(|v| !v.is_empty())
            {
                return Err(format!("unexpected {key}"));
            }
        }
        for key in [
            "profile",
            "hooks",
            "model_instructions_file",
            "experimental_compact_prompt_file",
            "instructions",
            "notify",
        ] {
            if effective.get(key).is_some_and(|v| !v.is_null()) {
                return Err(format!("unexpected {key}"));
            }
        }
        if effective["model_provider"] != "thalamus"
            || effective["approval_policy"] != "never"
            || effective["sandbox_mode"] != "read-only"
            || effective["project_doc_max_bytes"] != 0
            || effective["developer_instructions"] != "Private offline harness session."
        {
            return Err("effective launch pins changed".into());
        }
        let provider = &effective["model_providers"]["thalamus"];
        if provider["base_url"] != self.provider_url
            || provider["wire_api"] != "responses"
            || provider["env_key"] != TOKEN_ENV
            || provider["requires_openai_auth"] != false
            || provider["supports_websockets"] != false
        {
            return Err("effective provider changed".into());
        }
        for flag in ["plugins", "hooks", "plugin_hooks", "shell_tool"] {
            if effective["features"][flag] != false {
                return Err(format!("feature pin changed: {flag}"));
            }
        }
        let data = skills
            .get("data")
            .and_then(Value::as_array)
            .ok_or("skills/list omitted data")?;
        if data.len() != 1
            || data[0]["cwd"].as_str() != self.workspace().to_str()
            || data[0]["skills"].as_array().is_none_or(|v| !v.is_empty())
            || data[0]["errors"].as_array().is_none_or(|v| !v.is_empty())
        {
            return Err("unexpected skills or incomplete skill inventory".into());
        }
        Ok(())
    }

    pub fn audit_instruction_sources(&self, result: &Value) -> Result<()> {
        // ThreadStartResponse reports the instruction paths actually loaded.
        // No external instruction source is allowed in this scratch-only profile.
        let sources = result
            .get("instructionSources")
            .ok_or("thread/start omitted instructionSources")?;
        if sources.as_array().is_none_or(|v| !v.is_empty()) {
            return Err("unexpected instruction sources".into());
        }
        Ok(())
    }
}

pub fn validate_url(url: &str) -> Result<()> {
    let rest = url
        .strip_prefix("http://127.0.0.1:")
        .ok_or("provider must be explicit loopback HTTP")?;
    let (port, path) = rest.split_once('/').ok_or("provider URL requires a path")?;
    let port: u16 = port.parse().map_err(|_| "invalid provider port")?;
    if port == 0
        || port == 9999
        || !path
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"/-_".contains(&b))
    {
        return Err("unsafe provider URL (port 9999 is reserved)".into());
    }
    Ok(())
}
fn absent(path: &Path) -> Result<()> {
    match fs::symlink_metadata(path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e.to_string()),
        Ok(_) => Err(format!("unexpected ambient source: {}", path.display())),
    }
}
fn owned_directory(path: &Path) -> Result<()> {
    let metadata = fs::symlink_metadata(path).map_err(|e| e.to_string())?;
    if !metadata.is_dir() || metadata.file_type().is_symlink() {
        return Err("private directory replaced".into());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if metadata.uid()
            != thalamus_harness::process_identity::current_uid().map_err(|e| e.to_string())?
            || metadata.mode() & 0o077 != 0
        {
            return Err("private directory is not owner-only".into());
        }
    }
    Ok(())
}
fn owned_private_file(path: &Path) -> Result<()> {
    let metadata = fs::symlink_metadata(path).map_err(|e| e.to_string())?;
    if !metadata.is_file() {
        return Err("private config is not a regular file".into());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if metadata.uid()
            != thalamus_harness::process_identity::current_uid().map_err(|e| e.to_string())?
            || metadata.mode() & 0o077 != 0
        {
            return Err("private config is not owner-only".into());
        }
    }
    Ok(())
}
fn private_permissions(path: &Path) -> Result<()> {
    set_permissions(path, 0o700)
}
fn private_file_permissions(path: &Path) -> Result<()> {
    set_permissions(path, 0o600)
}
fn set_permissions(path: &Path, mode: u32) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(mode)).map_err(|e| e.to_string())
    }
    #[cfg(not(unix))]
    {
        let _ = (path, mode);
        Err("sealed launch requires Unix".into())
    }
}

#[cfg(test)]
mod tests;
