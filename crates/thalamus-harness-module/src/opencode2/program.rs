//! The OpenCode program a server is started from, and the version it says it has.

use super::*;
use crate::harness_ops::FileStamp;
use crate::proxy_env::{Asked, Harness};

#[derive(PartialEq, Eq)]
pub(super) struct Executable {
    path: PathBuf,
    stamp: FileStamp,
}

impl Opencode2Host {
    /// The configuration of a server started now, and what keeps its program from being
    /// deleted. Its error is the reply to a launch.
    pub(super) async fn launch_config(&self) -> Result<installed::Found, Value> {
        let Some(source) = &self.installed else {
            let tree = crate::runtime_trees::RuntimeTree::OpenCode2;
            if self.config.plugin == tree.folder(&self.data_root) {
                let root = self.data_root.clone();
                tokio::task::spawn_blocking(move || tree.prepare(&root))
                    .await
                    .map_err(|error| refusal("plugin_unavailable", error))?
                    .map_err(|error| refusal("plugin_unavailable", error))?;
            }
            return Ok(installed::Found {
                config: self.config.clone(),
                pin: None,
            });
        };
        source.launch(&self.config).await
    }

    /// What the launcher starts a server with: its folders and the host side of `config`,
    /// from [`Self::launch_config`].
    pub(super) fn host_config(&self, config: &Config) -> launcher::HostConfig {
        launcher::HostConfig {
            executable: config.executable.clone(),
            state_dir: self.state_dir.clone(),
            inventory_dir: self.inventory_dir.clone(),
            plugins: config.hosts.plugins.clone(),
            vault_accessor: self.vault_accessor(),
            env: self.host_env(),
            // Known only when a server is started: [`Self::proxy_variables`].
            proxy: Default::default(),
            auth: self.config.hosts.auth.clone(),
            logins: config.hosts.logins.clone(),
        }
    }

    /// The proxy settings for an OpenCode started now with the plugins' variables `own`, whose
    /// own are taken out of there.
    pub(super) async fn proxy_variables(
        &self,
        own: &mut BTreeMap<String, String>,
        providers: &Value,
    ) -> BTreeMap<String, String> {
        let asked = proxy_asked(own, providers);
        self.module.proxy.variables(asked).await
    }

    /// Whether the attached server was started with other proxy settings than a start now
    /// would give it.
    pub(super) fn proxy_change(&self) -> Option<crate::proxy_change::Change> {
        let secrets = self.secrets().ok()?;
        let program = self.program.lock().unwrap();
        self.module.proxy.look(program.as_ref()?, &secrets, || {
            let mut own = self.config.hosts.env.clone();
            let asked = proxy_asked(&mut own, &self.config.server_providers());
            Box::new(move || asked)
        })
    }

    /// The version the configured executable reports, probed exactly as a launch probes
    /// it before spawning the server.
    pub(crate) async fn executable_version(&self) -> Result<String, String> {
        // Held until the probe ended: the installed version may not be deleted under it.
        let found = self
            .launch_config()
            .await
            .map_err(|refused| refused.to_string())?;
        let path = &found.config.executable;
        let read_stamp = || FileStamp::read(path).map_err(|error| error.to_string());
        let executable = Executable {
            path: path.clone(),
            stamp: read_stamp()?,
        };
        if let Some((_, version)) = self
            .probed
            .lock()
            .unwrap()
            .as_ref()
            .filter(|(of, _)| *of == executable)
        {
            return Ok(version.clone());
        }
        let version = launcher::executable_version(&self.host_config(&found.config))
            .await
            .map_err(|error| error.to_string())?;
        // A replacement while --version was running makes the answer ambiguous.
        if executable.stamp != read_stamp()? {
            return Err("the executable changed during the version probe".into());
        }
        *self.probed.lock().unwrap() = Some((executable, version.clone()));
        Ok(version)
    }

    /// The version of the server that runs, or else of the executable the next one starts
    /// from. `None` when neither says. Doesn't wait for a server that is starting.
    pub(super) async fn serving_version(&self) -> Option<String> {
        if let Ok(server) = self.server.try_lock() {
            if let Some(version) = server.as_ref().and_then(|s| s.held.version.clone()) {
                return Some(version);
            }
        }
        self.executable_version().await.ok()
    }
}

fn proxy_asked(own: &mut BTreeMap<String, String>, providers: &Value) -> Asked {
    let harness = Harness {
        own,
        providers,
        knows_socks: false,
    };
    harness.asked()
}
