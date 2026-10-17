//! A controlled scratch workspace, not an isolation promise for arbitrary projects.
//!
//! The sealed config also fixes the session's tool policy. Codex keeps its own
//! `apply_patch` and shell tools, which run under Codex's `workspace-write` sandbox confined
//! to the private workspace with network access off. Web search and the goal tools are
//! switched off. The module's tools come only from the per-session MCP front
//! (`crate::mcp`), registered as `[mcp_servers.thalamus]` with
//! `default_tools_approval_mode = "approve"`. Without that setting Codex 0.144.0 sent an
//! `mcpServer/elicitation/request` for each MCP tool call and the turn waited on it, even
//! with approval policy `never` (`harness-step3-codex.md` §3.1). The effective-layer audit checks all of this against what Codex reports and records it as an
//! `EffectiveToolPolicy`.
use crate::gateway::{INSTANCE_ENV, INSTANCE_HEADER};
use crate::Result;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

pub const TOKEN_ENV: &str = "THALAMUS_CODEX_DUMMY_TOKEN";
pub const DUMMY_TOKEN: &str = "dummy-not-a-user-credential";
/// The model the sealed launch pins, and the one a gateway registration names.
pub const MODEL: &str = "gpt-5.4";
/// The sandbox Codex runs `apply_patch` and shell commands under. Its writable root is the
/// thread's `cwd`, which `Host` pins to the private workspace.
pub const SANDBOX_MODE: &str = "workspace-write";
/// Codex built-ins this profile keeps, by the names Codex 0.144.0 advertises to the model.
/// Shell is `exec_command` plus `write_stdin`.
pub const ALLOWED_BUILTINS: [&str; 3] = ["apply_patch", "exec_command", "write_stdin"];
/// Codex built-ins this profile switches off: `web_search = "disabled"` and
/// `features.goals = false` (measured to remove `get_goal`, `create_goal` and `update_goal`).
/// `update_plan`, `request_user_input`, `view_image` and `tool_search` have no measured
/// switch in 0.144.0 and remain; `request_user_input` is answered with a refusal.
pub const DISABLED_BUILTINS: [&str; 4] = ["web_search", "get_goal", "create_goal", "update_goal"];
/// Directories `create` makes under the private root, each owner-only.
const PRIVATE_DIRS: [&str; 6] = [
    "home",
    "codex",
    "workspace",
    "xdg-config",
    "xdg-data",
    "tmp",
];
/// The `[features]` table of the private config.
const PINNED_FEATURES: [(&str, bool); 5] = [
    ("plugins", false),
    ("hooks", false),
    ("plugin_hooks", false),
    ("shell_tool", true),
    ("goals", false),
];
/// Feature flags codex-cli 0.144.0 reports in the effective config without the private config
/// setting them, with the values measured on macOS arm64. The audit accepts exactly these
/// beside `PINNED_FEATURES`: any other flag, or a different value, could switch on a tool
/// this profile did not configure.
const MEASURED_DEFAULT_FEATURES: [(&str, Option<bool>); 7] = [
    ("network_proxy", None),
    ("auth_elicitation", Some(true)),
    ("memories", Some(false)),
    ("mentions_v2", Some(true)),
    ("remote_control", Some(false)),
    ("remote_plugin", Some(true)),
    ("tool_suggest", Some(true)),
];
/// The trust decision pinned for the private workspace. Without one, Codex 0.144.0's
/// `thread/start` under `workspace-write` writes `trust_level = "trusted"` for the workspace
/// into `config.toml` itself (measured), which would break the unchanged-config check.
/// Pinning "untrusted" keeps Codex from loading any project-local config layer from it.
const WORKSPACE_TRUST: &str = "untrusted";
/// Seconds Codex waits for the module front to answer MCP `initialize` before failing the
/// launch (`required = true`).
const FRONT_STARTUP_TIMEOUT_SEC: u64 = 10;

/// Where the per-session module-tool front listens and how Codex must call it. `McpServer`
/// produces one; `SealedConfig` writes it into `[mcp_servers.thalamus]`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToolFrontBinding {
    /// `http://127.0.0.1:<port>/mcp`.
    pub endpoint: String,
    /// The full `Authorization` header value, `Bearer ` and 64 lowercase hex digits.
    pub authorization: String,
    /// The front's frozen tool names, written as Codex's `enabled_tools`.
    pub tools: Vec<String>,
    /// Codex's own per-call timeout for this server, in whole seconds.
    pub tool_timeout_sec: u64,
}
impl ToolFrontBinding {
    /// Every value is restricted to characters that need no TOML escaping, so the rendered
    /// config cannot gain a key from a crafted endpoint, bearer or tool name.
    pub fn validate(&self) -> Result<()> {
        let port = self
            .endpoint
            .strip_prefix("http://127.0.0.1:")
            .and_then(|rest| rest.strip_suffix("/mcp"))
            .ok_or("tool front must be loopback http://127.0.0.1:<port>/mcp")?;
        match port.parse::<u16>() {
            // The canonical spelling only: no sign, no leading zeros.
            Ok(n) if n != 0 && n != 9999 && n.to_string() == port => {}
            _ => return Err("unsafe tool front port (port 9999 is reserved)".into()),
        }
        let secret = self
            .authorization
            .strip_prefix("Bearer ")
            .ok_or("tool front authorization must be a bearer")?;
        if secret.len() != 64
            || !secret
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        {
            return Err("tool front bearer must be 64 lowercase hex digits".into());
        }
        let mut seen = std::collections::BTreeSet::new();
        for tool in &self.tools {
            if !valid_tool_name(tool) || !seen.insert(tool) {
                return Err(format!("invalid or duplicate module tool name: {tool:?}"));
            }
        }
        if !(1..=3600).contains(&self.tool_timeout_sec) {
            return Err("tool timeout must be 1..=3600 seconds".into());
        }
        Ok(())
    }

    fn render(&self) -> String {
        let tools: Vec<String> = self.tools.iter().map(|t| format!("\"{t}\"")).collect();
        format!(
            "[mcp_servers.thalamus]\nurl = \"{}\"\nhttp_headers = {{ Authorization = \"{}\" }}\nenabled = true\nrequired = true\nstartup_timeout_sec = {FRONT_STARTUP_TIMEOUT_SEC}\ntool_timeout_sec = {}\ndefault_tools_approval_mode = \"approve\"\nenabled_tools = [{}]\n",
            self.endpoint,
            self.authorization,
            self.tool_timeout_sec,
            tools.join(", ")
        )
    }

    /// Recover a binding from text `render` wrote; anything else is `None`.
    fn parse(text: &str) -> Option<Self> {
        let mut lines = text.lines();
        let mut field = |prefix: &str, suffix: &str| -> Option<String> {
            Some(
                lines
                    .next()?
                    .strip_prefix(prefix)?
                    .strip_suffix(suffix)?
                    .to_owned(),
            )
        };
        field("[mcp_servers.thalamus]", "")?;
        let endpoint = field("url = \"", "\"")?;
        let authorization = field("http_headers = { Authorization = \"", "\" }")?;
        field("enabled = true", "")?;
        field("required = true", "")?;
        field(
            &format!("startup_timeout_sec = {FRONT_STARTUP_TIMEOUT_SEC}"),
            "",
        )?;
        let tool_timeout_sec = field("tool_timeout_sec = ", "")?.parse().ok()?;
        field("default_tools_approval_mode = \"approve\"", "")?;
        let list = field("enabled_tools = [", "]")?;
        let tools = if list.is_empty() {
            Vec::new()
        } else {
            list.split(", ")
                .map(|t| t.strip_prefix('"')?.strip_suffix('"').map(str::to_owned))
                .collect::<Option<Vec<_>>>()?
        };
        let binding = Self {
            endpoint,
            authorization,
            tools,
            tool_timeout_sec,
        };
        (binding.validate().is_ok() && binding.render() == text).then_some(binding)
    }

    /// `[mcp_servers.thalamus]` as Codex 0.144.0 reports it in the private user layer.
    fn layer(&self) -> Value {
        json!({
            "url": self.endpoint,
            "http_headers": {"Authorization": self.authorization},
            "enabled": true,
            "required": true,
            "startup_timeout_sec": FRONT_STARTUP_TIMEOUT_SEC as f64,
            "tool_timeout_sec": self.tool_timeout_sec as f64,
            "default_tools_approval_mode": "approve",
            "enabled_tools": self.tools,
        })
    }

    /// The same entry in the merged effective config, where Codex adds `environment_id`.
    fn effective(&self) -> Value {
        let mut entry = self.layer();
        entry["environment_id"] = json!("local");
        entry
    }
}

/// MCP tool names this profile accepts: what Codex can address inside the `mcp__thalamus`
/// namespace without escaping, and what can be written into TOML unquoted-safe.
pub fn valid_tool_name(name: &str) -> bool {
    (1..=64).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// What the effective-layer audit verified Codex will run with: the sandbox around its
/// built-ins, which built-ins it keeps and switched off, and the module tools it offers
/// through the MCP front. `Host::launch` refuses to start when any of it differs from the
/// sealed config.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EffectiveToolPolicy {
    pub sandbox_mode: String,
    pub network_access: bool,
    /// Extra writable roots beyond the thread's `cwd`; always empty here.
    pub writable_roots: Vec<String>,
    pub tmpdir_writable: bool,
    pub slash_tmp_writable: bool,
    pub allowed_builtins: Vec<String>,
    pub disabled_builtins: Vec<String>,
    /// The namespace Codex puts module tools under, `mcp__thalamus`.
    pub module_namespace: String,
    pub module_endpoint: String,
    pub module_tools: Vec<String>,
    /// Codex's approval mode for module tools; `approve` means no approval prompt.
    pub module_tool_approval: String,
}

#[derive(Debug)]
pub struct SealedConfig {
    root: PathBuf,
    text: String,
    layer: Value,
    provider_url: String,
    front: ToolFrontBinding,
}

impl SealedConfig {
    /// `root` must not exist. No user home, profile, auth, or project is copied.
    /// The only supported provider in this slice is a configured loopback HTTP URL, and
    /// the only MCP server is the session's module-tool front described by `front`.
    pub fn create(root: &Path, provider_url: &str, front: &ToolFrontBinding) -> Result<Self> {
        validate_url(provider_url)?;
        front.validate()?;
        fs::create_dir(root).map_err(|e| e.to_string())?;
        private_permissions(root)?;
        let root = fs::canonicalize(root).map_err(|e| e.to_string())?;
        validate_root(&root)?;
        for dir in PRIVATE_DIRS {
            let dir = root.join(dir);
            fs::create_dir(&dir).map_err(|e| e.to_string())?;
            private_permissions(&dir)?;
        }
        let config = Self::pinned(root, provider_url, front);
        fs::write(config.home().join("config.toml"), &config.text).map_err(|e| e.to_string())?;
        private_file_permissions(&config.home().join("config.toml"))?;
        config.audit_files()?;
        Ok(config)
    }

    /// Reopen a root that `create` made, so a new app-server can resume a thread whose
    /// rollout lives in it. The root must not be a symlink; it and every private directory
    /// must be owned by this user with no group or other access; the config file must be
    /// owner-only and hold exactly the bytes `create` writes for `provider_url` and some
    /// earlier front. A new app-server gets a new front (new port and bearer), so the
    /// `[mcp_servers.thalamus]` section is then rewritten for `front`, through an owner-only
    /// temporary file renamed over the config. The same ambient-source checks as `create`
    /// then run, and `Host::launch` reruns the effective-layer audit before any thread is
    /// resumed.
    pub fn open_existing(
        root: &Path,
        provider_url: &str,
        front: &ToolFrontBinding,
    ) -> Result<Self> {
        validate_url(provider_url)?;
        front.validate()?;
        if fs::symlink_metadata(root)
            .map_err(|e| e.to_string())?
            .file_type()
            .is_symlink()
        {
            return Err("private root is a symlink".into());
        }
        let root = fs::canonicalize(root).map_err(|e| e.to_string())?;
        validate_root(&root)?;
        for dir in std::iter::once(root.clone()).chain(PRIVATE_DIRS.iter().map(|d| root.join(d))) {
            owned_directory(&dir)?;
        }
        let config = Self::pinned(root, provider_url, front);
        let path = config.home().join("config.toml");
        owned_private_file(&path)?;
        let existing = fs::read_to_string(&path).map_err(|e| e.to_string())?;
        let base = base_text(provider_url, &config.workspace());
        let earlier_front = existing
            .strip_prefix(base.as_str())
            .and_then(ToolFrontBinding::parse);
        if earlier_front.is_none() {
            return Err("private config was replaced or modified".into());
        }
        if existing != config.text {
            let staged = config.home().join(".config.toml.new");
            absent(&staged)?;
            fs::write(&staged, &config.text).map_err(|e| e.to_string())?;
            private_file_permissions(&staged)?;
            fs::rename(&staged, &path).map_err(|e| e.to_string())?;
        }
        config.audit_files()?;
        Ok(config)
    }

    /// The pinned config for `provider_url` and `front` under `root`; writes nothing.
    fn pinned(root: PathBuf, provider_url: &str, front: &ToolFrontBinding) -> Self {
        let workspace = root.join("workspace");
        let text = format!("{}{}", base_text(provider_url, &workspace), front.render());
        let features: serde_json::Map<String, Value> = PINNED_FEATURES
            .iter()
            .map(|(name, on)| ((*name).to_owned(), json!(on)))
            .collect();
        let layer = json!({
            "model":"gpt-5.4", "model_provider":"thalamus", "approval_policy":"never", "sandbox_mode":SANDBOX_MODE,
            "project_doc_max_bytes":0, "developer_instructions":"Private offline harness session.",
            "check_for_update_on_startup":false,"cli_auth_credentials_store":"file","web_search":"disabled",
            "sandbox_workspace_write":{"writable_roots":[],"network_access":false,"exclude_tmpdir_env_var":true,"exclude_slash_tmp":true},
            "analytics":{"enabled":false},"feedback":{"enabled":false},
            "features":features,
            "skills":{"include_instructions":false,"bundled":{"enabled":false}},
            "model_providers":{"thalamus":{"name":"Thalamus configured Responses endpoint","base_url":provider_url,
                "wire_api":"responses","env_key":TOKEN_ENV,"supports_websockets":false,"requires_openai_auth":false,
                "request_max_retries":0,"stream_max_retries":0,"env_http_headers":instance_header()}},
            "mcp_servers":{crate::mcp::SERVER_NAME:front.layer()},
            "projects":{workspace.display().to_string():{"trust_level":WORKSPACE_TRUST}}
        });
        Self {
            root,
            text,
            layer,
            provider_url: provider_url.into(),
            front: front.clone(),
        }
    }

    /// The module-tool front this config registers.
    pub fn front(&self) -> &ToolFrontBinding {
        &self.front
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
        // A `.git` above the workspace is refused too: Codex would put that
        // checkout's path, remote URL, commit and dirty flag into every request's
        // metadata, so the private root must live outside any git checkout.
        for dir in self.workspace().ancestors() {
            for name in [
                "AGENTS.md",
                "AGENTS.override.md",
                ".agents",
                ".codex",
                ".git",
            ] {
                absent(&dir.join(name))?;
            }
        }
        Ok(())
    }

    /// Audit config/read(includeLayers=true) and skills/list(forceReload=true).
    /// Empty system layers are measured defaults; nonempty system/managed policy,
    /// profiles and project layers are never overridable evidence of isolation.
    /// Returns the tool policy that was verified.
    pub fn audit_effective(&self, config: &Value, skills: &Value) -> Result<EffectiveToolPolicy> {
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
        for key in ["plugins", "profiles", "marketplaces"] {
            if effective
                .get(key)
                .and_then(Value::as_object)
                .is_none_or(|v| !v.is_empty())
            {
                return Err(format!("unexpected {key}"));
            }
        }
        // `tools` and `apps` can each switch on model tools (web search, connector tools)
        // that this profile does not configure; codex-cli 0.144.0 reports both as null.
        for key in [
            "profile",
            "hooks",
            "model_instructions_file",
            "experimental_compact_prompt_file",
            "instructions",
            "notify",
            "tools",
            "apps",
        ] {
            if effective.get(key).is_some_and(|v| !v.is_null()) {
                return Err(format!("unexpected {key}"));
            }
        }
        if effective["model_provider"] != "thalamus"
            || effective["approval_policy"] != "never"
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
            || provider["env_http_headers"] != instance_header()
        {
            return Err("effective provider changed".into());
        }
        if effective["projects"] != self.layer["projects"] {
            return Err(format!("unexpected projects: {}", effective["projects"]));
        }
        let policy = self.audit_tool_policy(effective)?;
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
        Ok(policy)
    }

    /// The sandbox, built-in switches and MCP servers Codex reports, each compared with the
    /// sealed config. Every comparison is exact: an extra feature flag, MCP server or
    /// writable root, or a changed sandbox or approval mode, refuses the launch.
    fn audit_tool_policy(&self, effective: &Value) -> Result<EffectiveToolPolicy> {
        let sandbox = &effective["sandbox_workspace_write"];
        if effective["sandbox_mode"] != SANDBOX_MODE
            || *sandbox
                != json!({"writable_roots":[],"network_access":false,"exclude_tmpdir_env_var":true,"exclude_slash_tmp":true})
        {
            return Err(format!(
                "unexpected sandbox: {} {sandbox}",
                effective["sandbox_mode"]
            ));
        }
        if effective["web_search"] != "disabled" {
            return Err("unexpected built-in: web_search is not disabled".into());
        }
        let features = effective["features"]
            .as_object()
            .ok_or("effective config omitted features")?;
        let expected: BTreeMap<&str, Value> = PINNED_FEATURES
            .iter()
            .map(|(name, on)| (*name, json!(on)))
            .chain(
                MEASURED_DEFAULT_FEATURES
                    .iter()
                    .map(|(name, on)| (*name, json!(on))),
            )
            .collect();
        for (name, value) in features {
            if expected.get(name.as_str()) != Some(value) {
                return Err(format!("unexpected built-in feature: {name} = {value}"));
            }
        }
        for name in PINNED_FEATURES.iter().map(|(name, _)| name) {
            if !features.contains_key(*name) {
                return Err(format!("feature pin missing: {name}"));
            }
        }
        let servers = effective["mcp_servers"]
            .as_object()
            .ok_or("effective config omitted mcp_servers")?;
        if servers.len() != 1
            || servers.get(crate::mcp::SERVER_NAME) != Some(&self.front.effective())
        {
            return Err(format!(
                "unexpected MCP servers: only the module front may be registered, found {:?}",
                servers.keys().collect::<Vec<_>>()
            ));
        }
        Ok(EffectiveToolPolicy {
            sandbox_mode: SANDBOX_MODE.into(),
            network_access: false,
            writable_roots: Vec::new(),
            tmpdir_writable: false,
            slash_tmp_writable: false,
            allowed_builtins: ALLOWED_BUILTINS.iter().map(|s| (*s).into()).collect(),
            disabled_builtins: DISABLED_BUILTINS.iter().map(|s| (*s).into()).collect(),
            module_namespace: format!("mcp__{}", crate::mcp::SERVER_NAME),
            module_endpoint: self.front.endpoint.clone(),
            module_tools: self.front.tools.clone(),
            module_tool_approval: "approve".into(),
        })
    }

    /// `thread/start` and `thread/resume` replies report the sandbox and approval policy Codex
    /// will run the thread's tools under (measured shape on codex-cli 0.144.0). A thread whose
    /// runtime sandbox is not the sealed one is refused, whatever the config files said.
    pub fn audit_thread_sandbox(&self, result: &Value) -> Result<()> {
        let expected = json!({"type":"workspaceWrite","writableRoots":[],"networkAccess":false,"excludeTmpdirEnvVar":true,"excludeSlashTmp":true});
        if result["sandbox"] != expected || result["approvalPolicy"] != "never" {
            return Err(format!(
                "unexpected thread sandbox: {} approval {}",
                result["sandbox"], result["approvalPolicy"]
            ));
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

/// Every line of the private config except the module front's `[mcp_servers.thalamus]`
/// section, which `ToolFrontBinding::render` appends.
///
/// The provider's `env_http_headers` makes Codex send the launch token from
/// [`INSTANCE_ENV`] as [`INSTANCE_HEADER`] on every model request, compaction included.
/// The token itself is never written here: `Host::launch` puts it in the process
/// environment only, so it stays out of the config file, argv and the rollout.
fn base_text(provider_url: &str, workspace: &Path) -> String {
    let workspace = workspace.display();
    let features: String = PINNED_FEATURES
        .iter()
        .map(|(name, on)| format!("{name} = {on}\n"))
        .collect();
    format!(
        r#"model = "gpt-5.4"
model_provider = "thalamus"
approval_policy = "never"
sandbox_mode = "{SANDBOX_MODE}"
project_doc_max_bytes = 0
developer_instructions = "Private offline harness session."
check_for_update_on_startup = false
cli_auth_credentials_store = "file"
web_search = "disabled"
[sandbox_workspace_write]
writable_roots = []
network_access = false
exclude_tmpdir_env_var = true
exclude_slash_tmp = true
[analytics]
enabled = false
[feedback]
enabled = false
[features]
{features}[skills]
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
env_http_headers = {{ "{INSTANCE_HEADER}" = "{INSTANCE_ENV}" }}
[projects."{workspace}"]
trust_level = "{WORKSPACE_TRUST}"
"#
    )
}

/// The provider's `env_http_headers` table, as written and as Codex reports it.
fn instance_header() -> Value {
    json!({ INSTANCE_HEADER: INSTANCE_ENV })
}

/// The private root's path is written into the config as a quoted TOML key, so it must need
/// no escaping.
fn validate_root(root: &Path) -> Result<()> {
    let text = root.to_str().ok_or("private root is not UTF-8")?;
    if text
        .chars()
        .any(|c| c == '"' || c == '\\' || c.is_control())
    {
        return Err("private root path needs TOML escaping".into());
    }
    Ok(())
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

/// A front binding with a constant endpoint, bearer and tool list. `fixtures/effective-clean.json`
/// spells out exactly these values, so a config made with it audits clean against that fixture.
#[cfg(test)]
pub(crate) fn test_front() -> ToolFrontBinding {
    ToolFrontBinding {
        endpoint: "http://127.0.0.1:41235/mcp".into(),
        authorization: "Bearer 0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
            .into(),
        tools: vec!["echo".into()],
        tool_timeout_sec: 66,
    }
}

/// A clean-launch `config/read` reply for `config`: `fixtures/effective-clean.json` with its
/// config-file path and project-trust key, which depend on the private root, replaced by
/// `config`'s own paths.
#[cfg(test)]
pub(crate) fn clean_audit(config: &SealedConfig) -> Value {
    let mut audit: Value =
        serde_json::from_str(include_str!("../fixtures/effective-clean.json")).unwrap();
    audit["layers"][0]["name"]["file"] = json!(config.home().join("config.toml"));
    let projects =
        json!({config.workspace().display().to_string(): {"trust_level": WORKSPACE_TRUST}});
    audit["layers"][0]["config"]["projects"] = projects.clone();
    audit["config"]["projects"] = projects;
    audit
}

#[cfg(test)]
mod tests;
