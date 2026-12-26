//! Sign-in plugin updates keep the shared server, but only after an isolated launch
//! proves the candidate configuration loads. The holder may predate this module and
//! remains the only writer of its record; the module keeps accepted facts in its own sidecar.

use super::*;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::path::Path;
use thalamus_harness::process_identity::ProcessIdentity;
use thalamus_holder::record::{write_private_atomically, HolderRecord};
use tokio::{sync::watch, task::JoinHandle};

mod abandoned;

const TRIAL_GENERATION: u64 = 1;

pub(super) type Stop = watch::Receiver<()>;

pub(super) struct Trial {
    holder: ProcessIdentity,
    stop: watch::Sender<()>,
    task: JoinHandle<()>,
}

pub(super) async fn join_trials(tasks: Vec<JoinHandle<()>>) {
    for task in tasks {
        if let Err(error) = task.await {
            tracing::warn!(target: "opencode2", %error, "the sign-in plugin trial task stopped unexpectedly");
        }
    }
}

pub(super) async fn unless_stopped<T>(
    stop: Option<&mut Stop>,
    work: impl std::future::Future<Output = T>,
) -> Option<T> {
    match stop {
        Some(stop) => tokio::select! {
            biased;
            _ = stop.changed() => None,
            result = work => Some(result),
        },
        None => Some(work.await),
    }
}

pub(super) fn stopped() -> Value {
    refusal("host_unavailable", "the sign-in plugin trial was stopped")
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct Facts {
    holder: ProcessIdentity,
    pub facts: Value,
    digest: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    launch_digest: Option<String>,
    #[serde(default)]
    pub state: State,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum State {
    Pending,
    #[default]
    Applied,
}

impl Facts {
    pub(crate) fn held_digest(&self) -> &str {
        self.launch_digest.as_deref().unwrap_or(&self.digest)
    }

    pub(crate) fn needs_update(&self, current: &Value) -> bool {
        let current = redact(current.clone());
        auth_only(&self.facts, &current)
            || (self.state == State::Pending && same_launch_except_auth(&self.facts, &current))
    }

    fn redact(&mut self) {
        self.facts = redact(std::mem::take(&mut self.facts));
        let digest = crate::holder_launch::digest::launch_digest(&self.facts);
        self.launch_digest = Some(std::mem::replace(&mut self.digest, digest));
    }
}

// These configuration objects can contain secrets under arbitrary keys. Keep each
// object's digest, not an allowlist of values guessed to be safe. The original launch
// digest remains separate so updating the sidecar does not change holder placement.
fn redact(mut facts: Value) -> Value {
    if let Some(facts) = facts.as_object_mut() {
        for field in ["env", "providers", "auth", "logins"] {
            if let Some(value) = facts.get_mut(field) {
                *value = json!(crate::holder_launch::digest::launch_digest(value));
            }
        }
    }
    facts
}

#[cfg(test)]
static INTERRUPT_AFTER_CONFIG: Mutex<std::collections::BTreeSet<PathBuf>> =
    Mutex::new(std::collections::BTreeSet::new());

#[cfg(test)]
pub(crate) fn interrupt_after_config_for_test(root: &Path) {
    INTERRUPT_AFTER_CONFIG
        .lock()
        .unwrap()
        .insert(root.to_owned());
}

fn path(root: &Path, holder_id: &str) -> PathBuf {
    // Holder scans, including those in older modules, treat every .json as a holder
    // record. Keep the JSON sidecar under another extension so they ignore it.
    thalamus_holder::holders_dir(root).join(format!("{holder_id}.launch-facts"))
}

// Preflight, adoption and retries can read the same facts. Log each reason once per data
// folder in this process, without logging configuration values or sidecar contents.
fn unavailable<T>(root: &Path, reason: &'static str) -> Option<T> {
    static LOGGED: Mutex<BTreeSet<(PathBuf, &'static str)>> = Mutex::new(BTreeSet::new());
    let first = LOGGED
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .insert((root.to_owned(), reason));
    if first {
        tracing::info!(target: "opencode2", data_root = %root.display(), reason, "OpenCode 2 launch facts unavailable");
    }
    None
}

pub(crate) fn read(root: &Path, record: &HolderRecord) -> std::io::Result<Option<Facts>> {
    if record.host_id != held::HOST_ID {
        return Ok(unavailable(root, "not_opencode2_holder"));
    }
    read_server(root, record)
}

// Compatibility uses `read` for heads only: workers pick up auth updates at their
// next launch. Database backup still needs the old executable's facts for either server.
pub(super) fn read_any_server(root: &Path, record: &HolderRecord) -> Option<Facts> {
    read_server(root, record).ok().flatten()
}

fn read_server(root: &Path, record: &HolderRecord) -> std::io::Result<Option<Facts>> {
    if !matches!(
        record.host_id.as_str(),
        held::HOST_ID | held::WORKERS_HOST_ID
    ) {
        return Ok(unavailable(root, "not_opencode2_holder"));
    }
    let Some(facts) = load(root, &path(root, &record.host_id))? else {
        return Ok(None);
    };
    if facts.holder != record.holder.identity {
        return Ok(unavailable(root, "sidecar_holder_identity_mismatch"));
    }
    Ok(Some(facts))
}

fn load(root: &Path, sidecar: &Path) -> std::io::Result<Option<Facts>> {
    let bytes = match std::fs::read(sidecar) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(unavailable(root, "sidecar_not_found"));
        }
        Err(error) => {
            unavailable::<()>(root, "sidecar_unreadable");
            return Err(error);
        }
    };
    let Ok(mut facts) = serde_json::from_slice::<Facts>(&bytes) else {
        retire_invalid(root, sidecar);
        return Ok(unavailable(root, "sidecar_invalid"));
    };
    if facts.digest != crate::holder_launch::digest::launch_digest(&facts.facts) {
        retire_invalid(root, sidecar);
        return Ok(unavailable(root, "sidecar_digest_mismatch"));
    }
    if facts.launch_digest.is_none() {
        facts.redact();
        if save(sidecar, &facts).is_err() {
            retire_invalid(root, sidecar);
            unavailable::<()>(root, "sidecar_redaction_write_failed");
        }
    }
    Ok(Some(facts))
}

fn retire_invalid(root: &Path, sidecar: &Path) {
    if let Err(error) = std::fs::remove_file(sidecar) {
        if error.kind() != std::io::ErrorKind::NotFound {
            unavailable::<()>(root, "sidecar_remove_failed");
        }
    }
}

fn save(sidecar: &Path, facts: &Facts) -> std::io::Result<()> {
    write_private_atomically(sidecar, &serde_json::to_vec(facts)?)
}

/// The launch a running server is compared with, to give it newer sign-in plugins in place.
/// An installed OpenCode has none: a newer set is another version, and the server keeps only
/// the version it was started from from being deleted. It takes the newer set when replaced.
pub(crate) fn expectation(
    root: &Path,
    config: &crate::config::LaunchConfig,
) -> Option<(PathBuf, Value)> {
    if config.finds_opencode2 {
        return None;
    }
    let config = config.opencode2.as_ref()?;
    let Ok(facts) = launch_facts(config, true) else {
        return unavailable(root, "launch_facts_unmeasurable");
    };
    Some((root.to_owned(), facts))
}

/// Additions and removals still replace the server. An update keeps the plugin count
/// and changes only the paths or contents of the sign-in plugins already configured.
pub(crate) fn auth_only(old: &Value, new: &Value) -> bool {
    old != new && same_launch_except_auth(old, new)
}

fn same_launch_except_auth(old: &Value, new: &Value) -> bool {
    let (Some(old), Some(new)) = (old.as_object(), new.as_object()) else {
        return false;
    };
    let (Some(a), Some(b)) = (
        old.get("auth_plugins").and_then(Value::as_array),
        new.get("auth_plugins").and_then(Value::as_array),
    ) else {
        return false;
    };
    let families = |paths: &[Value]| {
        paths
            .iter()
            .filter_map(|plugin| plugin["path"].as_str())
            .filter_map(|path| crate::vault_relay::share::Plugin::from_path(Path::new(path)))
            .collect::<std::collections::BTreeSet<_>>()
    };
    a.len() == b.len()
        && families(a) == families(b)
        && old.len() == new.len()
        && old
            .iter()
            .all(|(key, value)| key == "auth_plugins" || new.get(key) == Some(value))
}

/// The vault shares a server started with `config` gets, one per sign-in plugin it loads.
pub(super) fn relay_plugins(config: &Config) -> Vec<crate::vault_relay::share::Plugin> {
    use crate::vault_relay::share::Plugin;
    config.hosts.plugins.iter().collect::<std::collections::BTreeSet<_>>().into_iter()
            .filter_map(|path| {
                let family = Plugin::from_path(path);
                if family.is_none() {
                    tracing::warn!(target: "vault_relay", path = %path.display(), "the configured plugin path names no unambiguous vault plugin family; it gets no vault share");
                }
                family
            })
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter().collect()
}

impl Opencode2Host {
    pub(super) async fn reap_abandoned_auth_checks(&self) {
        let root = self.data_root.clone();
        match tokio::task::spawn_blocking(move || {
            // Retire both old sidecars even if neither server will be adopted.
            for id in [held::HOST_ID, held::WORKERS_HOST_ID] {
                let _ = load(&root, &path(&root, id));
            }
            abandoned::reap(&root)
        })
        .await
        {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                tracing::warn!(target: "opencode2", %error, "could not scan for abandoned sign-in checks")
            }
            Err(error) => {
                tracing::warn!(target: "opencode2", %error, "the abandoned sign-in check scan stopped")
            }
        }
    }

    #[cfg(test)]
    pub(super) fn record_launch_facts(&self, record: &HolderRecord) -> std::io::Result<()> {
        self.record_config_launch_facts(record, &self.config)
    }

    pub(super) fn record_config_launch_facts(
        &self,
        record: &HolderRecord,
        config: &Config,
    ) -> std::io::Result<()> {
        let facts = launch_facts(config, self.module.vault_relay.get().is_some())?;
        self.write_launch_facts(record, facts, State::Applied)
    }

    fn write_launch_facts(
        &self,
        record: &HolderRecord,
        facts: Value,
        state: State,
    ) -> std::io::Result<()> {
        let mut recorded = Facts {
            holder: record.holder.identity.clone(),
            digest: crate::holder_launch::digest::launch_digest(&facts),
            facts,
            state,
            launch_digest: None,
        };
        recorded.redact();
        save(&path(&self.data_root, self.role.holder_id()), &recorded)
    }

    // Called with the server lock held, so only one trial starts for a holder even
    // if its attachment closes and the module adopts it again.
    pub(super) fn update_auth_plugins(&self, record: &HolderRecord) {
        if self.installed.is_some() {
            // Its record of facts is only read before a new server opens the database.
            return;
        }
        let latest = self.compat().model_paths();
        let Ok(old) = read(&self.data_root, record) else {
            return;
        };
        // The live server keeps its launch environment. Test and record the plugin
        // update with those paths, even if a newer catalog is ready for its next launch.
        let held_paths = if old.is_some() && latest.is_some() {
            crate::model_facts::held::read(&self.holders_dir, record)
        } else {
            None
        };
        let config = self.config_with_model_paths(held_paths.as_ref().or(latest.as_ref()));
        let Ok(facts) = launch_facts(&config, self.module.vault_relay.get().is_some()) else {
            return;
        };
        let Some(old) = old else {
            // A server an earlier build launched has no sidecar. When it runs exactly the
            // launch this build would make, record that now, so a later sign-in plugin
            // update can be applied in place instead of replacing the server.
            if crate::holder_launch::digest::launch_digest(&facts) == record.launch_digest {
                if let Err(error) = self.write_launch_facts(record, facts, State::Applied) {
                    tracing::warn!(target: "opencode2", %error, "could not record the adopted OpenCode 2 server's launch facts");
                }
            }
            return;
        };
        if !old.needs_update(&facts) {
            return;
        }
        let Some(host) = self.this.get().and_then(std::sync::Weak::upgrade) else {
            return;
        };
        let mut trials = self.auth_plugin_trials.lock().unwrap();
        trials.retain(|trial| !trial.task.is_finished());
        let holder = record.holder.identity.clone();
        if trials.iter().any(|trial| trial.holder == holder) {
            return;
        }
        let (stop, mut stopped) = watch::channel(());
        let identity = holder.clone();
        let task = tokio::spawn(async move {
            let result = match host
                .check_auth_plugins_until_stopped(config, Some(&mut stopped))
                .await
            {
                Ok(Some(config)) => Ok(config),
                Ok(None) => return,
                Err(error) if stopped.has_changed().is_err() => {
                    tracing::warn!(target: "opencode2", %error, "could not clean up the stopped sign-in plugin trial");
                    return;
                }
                Err(error) => Err(error),
            };
            let server = host.server.lock().await;
            if let Some(current) = server.as_ref().filter(|current| {
                current.held.record.holder.identity == identity && current.held.ended().is_none()
            }) {
                host.apply_auth_plugins(&current.held.record, facts, result);
            }
        });
        trials.push(Trial { holder, stop, task });
    }

    // Close the cancellation signals while the server lock still excludes adoption.
    // The caller must release that lock before joining the tasks.
    pub(super) fn cancel_auth_plugin_trials(&self) -> Vec<JoinHandle<()>> {
        std::mem::take(&mut *self.auth_plugin_trials.lock().unwrap())
            .into_iter()
            .map(|Trial { stop, task, .. }| {
                drop(stop);
                task
            })
            .collect()
    }

    #[cfg(test)]
    pub(crate) async fn wait_for_auth_plugin_trials(&self) {
        tokio::time::timeout(std::time::Duration::from_secs(60), async {
            while self
                .auth_plugin_trials
                .lock()
                .unwrap()
                .iter()
                .any(|trial| !trial.task.is_finished())
            {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the sign-in plugin trial did not finish");
    }

    fn apply_auth_plugins(
        &self,
        record: &HolderRecord,
        facts: Value,
        result: Result<Value, String>,
    ) {
        let result = result.and_then(|config| {
            // Copy the exact configuration the launcher tested, including its encoded
            // plugin URIs. No live data or database is copied into the test server.
            let live = self.state_dir.join("opencode.json");
            // A crash between the two renames must not leave old facts claiming that
            // the new config was never installed. Pending facts force a checked rewrite
            // on the next start, even when it asks for the original configuration.
            self.write_launch_facts(record, facts.clone(), State::Pending)
                .map_err(|e| e.to_string())?;
            write_private_atomically(
                &live,
                &serde_json::to_vec(&config).map_err(|e| e.to_string())?,
            )
            .map_err(|e| e.to_string())?;
            self.loader.reset();
            self.forget_models();
            #[cfg(test)]
            if INTERRUPT_AFTER_CONFIG
                .lock()
                .unwrap()
                .remove(&self.data_root)
            {
                return Err(
                    "interrupted after config rename before facts were marked applied".into(),
                );
            }
            self.write_launch_facts(record, facts, State::Applied)
                .map_err(|e| e.to_string())
        });
        if let Err(error) = result {
            let plugins = self
                .config
                .hosts
                .plugins
                .iter()
                .map(|p| p.display().to_string())
                .collect::<Vec<_>>()
                .join(", ");
            let blocked = serde_json::from_str::<Value>(&error)
                .ok()
                .filter(machine_config::is_refusal);
            let explanation = blocked
                .as_ref()
                .and_then(|refusal| refusal["message"].as_str())
                .unwrap_or(&error);
            let reason =
                format!("OpenCode 2 sign-in plugin update ({plugins}) failed: {explanation}");
            // A refused trial launch already warned with the configuration path.
            if blocked.is_none() {
                tracing::warn!(target: "opencode2", %reason, "keeping the shared server after its sign-in plugin update failed");
            }
            *self.auth_plugin_failure.lock().unwrap() = Some(reason);
        }
    }

    #[cfg(test)]
    async fn check_auth_plugins(&self) -> Result<Value, String> {
        let config = self.config_with_model_paths(self.compat().model_paths().as_ref());
        self.check_auth_plugins_until_stopped(config, None)
            .await
            .map(|config| config.expect("a check without a stop signal runs to completion"))
    }

    async fn check_auth_plugins_until_stopped(
        &self,
        config: Config,
        mut stop: Option<&mut Stop>,
    ) -> Result<Option<Value>, String> {
        let root = self
            .data_root
            .join(format!("{}{}", abandoned::PREFIX, message_id()));
        thalamus_holder::record::private_dir(&root).map_err(|e| e.to_string())?;
        let test = Arc::new(Self::new_server(
            self.ledger.clone(),
            config,
            None,
            &root,
            ServerRole::Heads,
            Arc::new(Module::new(&root)),
        ));
        // Use the normal holder/launcher path so the plugins' registration requests
        // reach this module's endpoint. There are no sessions in the private tree.
        if let Some(this) = self.this.get() {
            let _ = test.this.set(this.clone());
        }
        if let Some(vault) = self.module.vault_relay.get() {
            test.set_vault_relay(vault.clone());
        }
        // The test server's holder is discarded with it, so its secret stays in this
        // process ([`crate::module_secrets::Secrets::in_memory`]), never in Claustrum.
        test.set_secrets(crate::module_secrets::Secrets::in_memory());
        #[cfg(test)]
        if let Some(paths) = self.seams.machine_config.get() {
            let _ = test.seams.machine_config.set(paths.clone());
        }
        let mut server = None;
        let started = test
            .launch_until_stopped(&mut server, TRIAL_GENERATION, stop.as_deref_mut())
            .await;
        let result = match started {
            Ok(client) => {
                let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
                let check = tokio::time::timeout_at(deadline, async {
                    let config: Value = serde_json::from_slice(
                        &std::fs::read(test.state_dir.join("opencode.json"))
                            .map_err(|e| e.to_string())?,
                    )
                    .map_err(|e| e.to_string())?;
                    let plugins = self
                        .vault_accessor()
                        .into_iter()
                        .chain(self.config.hosts.plugins.clone())
                        .chain([self.config.loaded_plugin().to_owned()])
                        .map(std::fs::canonicalize)
                        .collect::<std::io::Result<Vec<_>>>()
                        .map_err(|e| e.to_string())?;
                    loop {
                        let listing = client
                            .get_bytes("/api/plugin")
                            .await
                            .map_err(|e| e.to_string())?;
                        let listing: Value =
                            serde_json::from_slice(&listing).map_err(|e| e.to_string())?;
                        if let Some(failed) = listing["data"]
                            .as_array()
                            .and_then(|rows| rows.iter().find(|p| p["state"]["status"] == "failed"))
                        {
                            return Err(format!(
                                "plugin {} failed to load: {}",
                                failed["source"]["path"], failed["state"]
                            ));
                        }
                        if plugins
                            .iter()
                            .all(|p| crate::plugin_swap::active(&listing, p))
                        {
                            return Ok(config);
                        }
                        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    }
                });
                match unless_stopped(stop, check).await {
                    None => Ok(None),
                    Some(Err(_)) => Err("plugins were not all active within 30 s".into()),
                    Some(Ok(result)) => result.map(Some),
                }
            }
            Err(_) if stop.is_some_and(|stop| stop.has_changed().is_err()) => Ok(None),
            Err(error) => Err(error.to_string()),
        };
        let reason = "auth_plugin_check_complete";
        if let Some(server) = server.take() {
            server.held.stop(reason).await?;
            let _ = server.held.end(STOP_WITHIN).await;
            drop(server);
        } else if let Some(record) =
            test.holder_record()
                .map_err(|e| e.to_string())?
                .filter(|record| {
                    thalamus_holder::record::absence(record)
                        != thalamus_holder::record::Absence::Gone
                })
        {
            // A cancelled launch can leave a private holder before readiness or even
            // during its first attachment. Use a newer generation to stop it without
            // a readiness probe, and receive the exit notice so the holder can leave.
            let attached = thalamus_holder::attached::Attached::attach(
                &test.secrets().map_err(|e| e.to_string())?,
                &record,
                TRIAL_GENERATION + 1,
                test.waits().0,
                test.events.0.clone(),
                None,
                test.compat().as_ref(),
            )
            .await?;
            if attached.ended().is_none() {
                attached.stop(reason).await?;
                let _ = attached.end(STOP_WITHIN).await;
            }
        }
        // Never erase the process inventory until the holder proves all its processes
        // gone. A failed cleanup is degraded, not permission to signal an unrelated pid.
        test.gone_within(STOP_WITHIN).await?;
        std::fs::remove_dir_all(root).map_err(|e| e.to_string())?;
        result
    }
}

#[cfg(test)]
mod tests;
