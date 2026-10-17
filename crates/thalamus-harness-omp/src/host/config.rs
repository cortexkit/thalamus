use super::{Error, Result};
use std::collections::BTreeMap;
use std::fs::{self, DirBuilder, OpenOptions};
use std::io::Write;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::{Path, PathBuf};

pub const OMP_VERSION: &str = "omp/18.11.1";
pub const BUN_VERSION: &str = "1.4.2";

/// Accept only the OMP/Bun pair used to measure launch, hooks and RPC behavior.
/// OMP exposes no separately negotiated extension-API version, so a nearby release
/// cannot establish compatibility. The installed 18.10.4 is refused (design §9).
pub fn qualify_version(omp: &str, bun: &str) -> Result<()> {
    if omp.trim() != OMP_VERSION || bun.trim() != BUN_VERSION {
        return Err(Error::Refused("unqualified OMP/Bun version"));
    }
    Ok(())
}

/// Only a private, tool-free, loopback completions host is supported in these first slices.
/// Project cwd, provider credentials, alternate APIs and arbitrary extensions are withheld
/// until request refusal, history transformation and tool authorization are tested against
/// the real packages on each enabled path (OMP design §4.3, §11.4–5).
#[derive(Clone, Debug)]
pub struct HostConfig {
    pub bun: PathBuf,
    pub omp_cli: PathBuf,
    /// Must not exist; every launch gets its own owner-only tree.
    pub root: PathBuf,
    pub model_base_url: String,
}

#[derive(Debug)]
pub struct PrivateConfig {
    pub root: PathBuf,
    pub agent: PathBuf,
    pub home: PathBuf,
    pub cwd: PathBuf,
    pub sessions: PathBuf,
    pub bridge: PathBuf,
    pub model_base_url: String,
    pub(crate) env: BTreeMap<String, String>,
}

pub fn prepare(config: &HostConfig) -> Result<PrivateConfig> {
    validate_url(&config.model_base_url)?;
    for path in [&config.root, &config.bun, &config.omp_cli] {
        if !path.is_absolute() {
            return Err(Error::Refused("launch paths must be absolute"));
        }
    }
    DirBuilder::new().mode(0o700).create(&config.root)?;
    let root = fs::canonicalize(&config.root)?;
    refuse_ambient_discovery(&root)?;
    for name in [
        "agent", "home", "cwd", "sessions", "tmp", "config", "data", "cache", "state",
    ] {
        DirBuilder::new().mode(0o700).create(root.join(name))?;
    }
    let agent = root.join("agent");
    let home = root.join("home");
    let cwd = root.join("cwd");
    let sessions = root.join("sessions");
    let bridge = root.join("bridge.mjs");
    // OMP uses YAML, not Pi's settings.json/models.json (design §2.8 and §4.3).
    // JSON is a YAML subset; serialize values rather than interpolating unquoted URLs.
    private_write(&agent.join("config.yml"), settings().as_bytes())?;
    let models = serde_json::json!({"providers": {"thalamus": {
        "baseUrl": config.model_base_url, "api": "openai-completions", "auth": "none",
        "models": [{"id": "fixture", "name": "Private fixture", "reasoning": false,
            "input": ["text"], "supportsTools": false, "contextWindow": 128000, "maxTokens": 4096,
            "cost": {"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0}}]
    }}});
    private_write(
        &agent.join("models.yml"),
        &serde_json::to_vec_pretty(&models)?,
    )?;
    private_write(&bridge, include_bytes!("../../bridge/launch.mjs"))?;
    let env = BTreeMap::from([
        ("PATH".into(), "/usr/bin:/bin".into()),
        ("HOME".into(), home.to_string_lossy().into_owned()),
        (
            "TMPDIR".into(),
            root.join("tmp").to_string_lossy().into_owned(),
        ),
        (
            "PI_CODING_AGENT_DIR".into(),
            agent.to_string_lossy().into_owned(),
        ),
        (
            "XDG_CONFIG_HOME".into(),
            root.join("config").to_string_lossy().into_owned(),
        ),
        (
            "XDG_DATA_HOME".into(),
            root.join("data").to_string_lossy().into_owned(),
        ),
        (
            "XDG_CACHE_HOME".into(),
            root.join("cache").to_string_lossy().into_owned(),
        ),
        (
            "XDG_STATE_HOME".into(),
            root.join("state").to_string_lossy().into_owned(),
        ),
        (
            "THALAMUS_OMP_BRIDGE".into(),
            root.join("bridge.sock").to_string_lossy().into_owned(),
        ),
        (
            "THALAMUS_OMP_MODEL_BASE_URL".into(),
            config.model_base_url.clone(),
        ),
    ]);
    Ok(PrivateConfig {
        root,
        agent,
        home,
        cwd,
        sessions,
        bridge,
        model_base_url: config.model_base_url.clone(),
        env,
    })
}

fn settings() -> String {
    serde_json::json!({
        "compaction": {"enabled": false},
        "mcp": {"enableProjectConfig": false},
        "providers": {"openaiWebsockets": "off", "openaiLiveSteering": false}
    })
    .to_string()
}

fn validate_url(url: &str) -> Result<()> {
    let port = url
        .strip_prefix("http://127.0.0.1:")
        .and_then(|v| v.strip_suffix("/v1"))
        .and_then(|v| v.parse::<u16>().ok());
    if !matches!(port, Some(1..=9998 | 10000..=65535)) {
        return Err(Error::Refused(
            "only a private loopback provider is allowed; port 9999 is forbidden",
        ));
    }
    Ok(())
}

fn refuse_ambient_discovery(root: &Path) -> Result<()> {
    // Slice-1 restriction, not product context policy: project AGENTS.md is wanted in
    // real use, global user settings are not. Until project discovery can be admitted
    // independently of MCP/extensions, only an empty private cwd is supported (§4.3).
    // Check physical ancestors through the filesystem root, not only the git boundary.
    // The superset includes SOURCE_PATHS in pinned discovery/helpers.ts:41–96;
    // discovery/builtin.ts:939–970 also reads the nearest .omp/AGENTS.md.
    for ancestor in root.ancestors() {
        for candidate in [
            "AGENTS.md",
            "CLAUDE.md",
            "GEMINI.md",
            "CONTEXT.md",
            "copilot-instructions.md",
            ".omp",
            ".pi",
            ".claude",
            ".codex",
            ".gemini",
            ".cursor",
            ".windsurf",
            ".vscode",
            ".opencode",
            ".config",
            ".codeium",
            ".cline",
            ".clinerules",
            ".github",
            ".mcp.json",
            "mcp.json",
            "config.yml",
            "opencode.json",
            "opencode.jsonc",
        ] {
            match fs::symlink_metadata(ancestor.join(candidate)) {
                Ok(_) => {
                    return Err(Error::Refused(
                        "ambient discovery candidate above private cwd",
                    ))
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
    }
    Ok(())
}

pub(crate) fn private_write(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    Ok(())
}

impl PrivateConfig {
    pub(crate) fn arguments(&self, resume: Option<&Path>) -> Vec<std::ffi::OsString> {
        let mut args: Vec<std::ffi::OsString> = [
            "--mode",
            "rpc",
            "--no-tools",
            "--no-extensions",
            "--no-skills",
            "--no-rules",
            "--no-lsp",
            "--no-title",
            "--no-prewalk",
            "--no-pty",
            "--model",
            "thalamus/fixture",
        ]
        .into_iter()
        .map(Into::into)
        .collect();
        args.extend([
            "--session-dir".into(),
            self.sessions.as_os_str().to_owned(),
            "--trusted-extension".into(),
            self.bridge.as_os_str().to_owned(),
        ]);
        if let Some(path) = resume {
            args.extend(["--session".into(), path.as_os_str().to_owned()]);
        }
        args
    }
}
