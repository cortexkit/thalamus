//! Pi's private process is owned by the same session slot as the OpenCode hosts.
use crate::{bridge::Launch, lanes, management::OpenModel, Error};
use async_trait::async_trait;
use serde::Deserialize;
use serde_json::Value;
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};
use thalamus_harness::contract::*;
use thalamus_harness_opencode::runner as oc;
use thalamus_harness_pi::{host, runner};

pub const NATIVE_TOOLS_UNAVAILABLE: &str = "pi_native_tools_adapter_unavailable";

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub executable: PathBuf,
    pub node: PathBuf,
    pub extension: PathBuf,
    /// Parent directory for fresh launch HOME, agent state and temporary directories;
    /// none of these may reuse the operator's agent directory.
    pub agent_dir_root: PathBuf,
    pub provider: String,
    pub model: String,
    pub models: Value,
    #[serde(default)]
    pub retry: Option<Value>,
}
pub struct Current(pub Arc<dyn oc::Currentness>);
#[async_trait]
impl runner::Currentness for Current {
    async fn still_current(
        &self,
        id: &DeliveryId,
        session: &SessionId,
        class: DeliveryClass,
    ) -> Result<bool, runner::CurrentnessError> {
        self.0
            .still_current(id, session, class)
            .await
            .map_err(|_| runner::CurrentnessError::Unavailable)
    }
}
pub struct Clock(pub Arc<dyn oc::Clock>);
impl runner::Clock for Clock {
    fn now(&self) -> thalamus_harness::ledger::Timestamp {
        self.0.now()
    }
}
/// The module retains Pi's process handle and attaches its stdin/stdout to the runner.
/// Launch directories are fresh and cannot be reused for cross-launch resume, so the
/// runner must not implicitly start a second process outside the module's session slot.
struct NoLaunch;
#[async_trait]
impl runner::Launcher for NoLaunch {
    async fn launch(
        &self,
        _: &HostHandle,
        _: &NativeSessionId,
        _: runner::LaunchMode,
    ) -> Result<runner::PiStdio, runner::LaunchError> {
        Err(runner::LaunchError::Unavailable)
    }
}
// Each launch input stays a separate argument, as in the OpenCode host starts.
#[allow(clippy::too_many_arguments)]
pub async fn start(
    config: &Config,
    root: &Path,
    name: &str,
    project_root: &Path,
    model: Option<&OpenModel>,
    bridge_url: &str,
    launch: &Launch,
    bootstrap: Option<&crate::management::Bootstrap>,
) -> Result<(lanes::Host, host::PiStdio, HostHandle, NativeSessionId), Error> {
    if !config.agent_dir_root.is_absolute() {
        return Err("pi_agent_dir_root_relative".into());
    }
    std::fs::create_dir_all(&config.agent_dir_root)?;
    let native = NativeSessionId(host::new_session_id());
    let (host, stdio) = host::start(
        host::HostConfig {
            executable: config.executable.clone(),
            node: config.node.clone(),
            project_dir: project_root.to_owned(),
            launch_dir: config.agent_dir_root.join(name),
            session_dir: root.join("pi-sessions").join(name),
            inventory_dir: root.join("pi-hosts"),
            provider: model.map_or_else(|| config.provider.clone(), |m| m.provider.clone()),
            model: model.map_or_else(|| config.model.clone(), |m| m.id.clone()),
            models: config.models.clone(),
            retry: config.retry.clone(),
            system: bootstrap.and_then(|b| b.system.clone()),
            disabled_builtins: bootstrap
                .and_then(|b| b.disabled_builtins.clone())
                .unwrap_or_default(),
        },
        host::SessionStart::Open(native.0.clone()),
        host::BridgeLaunch {
            extension: config.extension.clone(),
            url: bridge_url.to_owned(),
            token: launch.token.clone(),
        },
    )
    .await?;
    Ok((
        lanes::Host::Pi(Arc::new(tokio::sync::Mutex::new(host))),
        stdio,
        HostHandle {
            id: HostId(name.into()),
            harness: HarnessIdentity::Pi,
        },
        native,
    ))
}
pub fn runner(
    ledger: crate::management::SharedLedger,
    current: Arc<dyn oc::Currentness>,
    clock: Arc<dyn oc::Clock>,
    launch: &Launch,
    facts: HostFacts,
    session_id: Option<SessionId>,
) -> runner::Runner {
    runner::Runner::new(
        ledger,
        Arc::new(Current(current)),
        Arc::new(Clock(clock)),
        Arc::new(NoLaunch),
        facts,
        runner::RunnerOptions {
            session_id,
            admission: Arc::new(launch.clone()),
            ..Default::default()
        },
    )
}
