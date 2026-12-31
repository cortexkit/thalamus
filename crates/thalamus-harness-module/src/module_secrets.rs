//! Thalamus's private values in Claustrum. No operation falls back to disk.

use crate::proxy_change::{Kept, Variables};
use crate::runner::daemon_upgrade::Upgrade;
use crate::vault_relay::{capability, share::Plugin, HostVault, HostedRelay};
use crate::wire::start_hold::VaultWait;
use cortexkit_claustrum_client::{
    ClaustrumCredentialResolver, CredentialErrorClass, CredentialResolver, CredentialResolverError,
    CredentialResolverFuture, ModuleSecret, ModuleSecretError, ModuleSecretSummary,
    ModuleSecretWritten, ResolvedCredential, ScopedCredentialListing, Secret,
};
use std::{
    collections::BTreeMap,
    path::Path,
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};
use thalamus_holder::record::{absence, Absence};

const BACKOFF: Duration = Duration::from_millis(250);

/// How long a stopped host's secret may take to delete. One that stays harms nothing: the next
/// start discards it ([`Secrets::prune_gone`]).
pub(crate) const DELETE_WITHIN: Duration = Duration::from_secs(2);

pub(crate) mod memory;
#[cfg(test)]
pub(crate) mod test_daemon;
#[cfg(test)]
#[path = "../tests/support/module_secrets_fixture.rs"]
mod test_wire_fixture;
#[cfg(test)]
mod tests;

#[async_trait::async_trait]
pub(crate) trait Vault: Send + Sync {
    async fn list(&self) -> Result<Vec<ModuleSecretSummary>, ModuleSecretError>;
    async fn get(&self, name: &str) -> Result<ModuleSecret, ModuleSecretError>;
    async fn put(
        &self,
        name: &str,
        value: Secret<Vec<u8>>,
        version: Option<u64>,
    ) -> Result<ModuleSecretWritten, ModuleSecretError>;
    async fn delete(&self, name: &str, version: Option<u64>) -> Result<(), ModuleSecretError>;
}

struct LiveVault {
    resolver: ClaustrumCredentialResolver,
    upgrade: Arc<Upgrade>,
}

impl LiveVault {
    async fn call<T, E, F, Fut>(
        &self,
        read: bool,
        mut call: F,
        retry: impl Fn(&E) -> bool,
    ) -> Result<T, E>
    where
        E: From<CredentialResolverError>,
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = Result<T, E>>,
    {
        if !self.upgrade.ready().await {
            return Err(CredentialResolverError::unavailable().into());
        }
        let generation = self.upgrade.generation();
        let result = call().await;
        if read
            && result.as_ref().is_err_and(retry)
            && self.upgrade.cut_off(generation)
            && self.upgrade.ready().await
        {
            return call().await;
        }
        result
    }
}

fn secret_transport(error: &ModuleSecretError) -> bool {
    matches!(error, ModuleSecretError::Other(error) if error.is_transport())
}

#[async_trait::async_trait]
impl Vault for LiveVault {
    async fn list(&self) -> Result<Vec<ModuleSecretSummary>, ModuleSecretError> {
        self.call(
            true,
            || self.resolver.module_secret_list(),
            secret_transport,
        )
        .await
    }
    async fn get(&self, name: &str) -> Result<ModuleSecret, ModuleSecretError> {
        self.call(
            true,
            || self.resolver.module_secret_get(name),
            secret_transport,
        )
        .await
    }
    async fn put(
        &self,
        name: &str,
        value: Secret<Vec<u8>>,
        version: Option<u64>,
    ) -> Result<ModuleSecretWritten, ModuleSecretError> {
        if !self.upgrade.ready().await {
            return Err(CredentialResolverError::unavailable().into());
        }
        self.resolver
            .module_secret_put(name, value, version, None)
            .await
    }
    async fn delete(&self, name: &str, version: Option<u64>) -> Result<(), ModuleSecretError> {
        if !self.upgrade.ready().await {
            return Err(CredentialResolverError::unavailable().into());
        }
        self.resolver.module_secret_delete(name, version).await
    }
}

impl CredentialResolver for LiveVault {
    fn resolve<'a>(
        &'a self,
        handle: &'a str,
        min_ttl_ms: Option<u64>,
        force_refresh: bool,
    ) -> CredentialResolverFuture<'a, Result<ResolvedCredential, CredentialResolverError>> {
        Box::pin(self.call(
            !force_refresh,
            move || self.resolver.resolve(handle, min_ttl_ms, force_refresh),
            CredentialResolverError::is_transport,
        ))
    }

    fn get_scoped<'a>(
        &'a self,
        credential_id: &'a str,
    ) -> CredentialResolverFuture<'a, Result<ResolvedCredential, CredentialResolverError>> {
        Box::pin(self.call(
            true,
            || self.resolver.get_scoped(credential_id),
            CredentialResolverError::is_transport,
        ))
    }

    fn get_scoped_with_min_ttl<'a>(
        &'a self,
        credential_id: &'a str,
        min_ttl_ms: u64,
    ) -> CredentialResolverFuture<'a, Result<ResolvedCredential, CredentialResolverError>> {
        Box::pin(self.call(
            true,
            move || {
                self.resolver
                    .get_scoped_with_min_ttl(credential_id, min_ttl_ms)
            },
            CredentialResolverError::is_transport,
        ))
    }

    fn list_scoped(
        &self,
    ) -> CredentialResolverFuture<'_, Result<ScopedCredentialListing, CredentialResolverError>>
    {
        Box::pin(self.call(
            true,
            || self.resolver.list_scoped(),
            CredentialResolverError::is_transport,
        ))
    }

    fn report_auth_failure<'a>(
        &'a self,
        credential_id: &'a str,
        record_version: u64,
        status: u16,
    ) -> CredentialResolverFuture<'a, Result<bool, CredentialResolverError>> {
        Box::pin(self.call(
            false,
            move || {
                self.resolver
                    .report_auth_failure(credential_id, record_version, status)
            },
            CredentialResolverError::is_transport,
        ))
    }

    fn report_condition<'a>(
        &'a self,
        credential_id: &'a str,
        record_version: u64,
        reason: &'a str,
        provider_status: u16,
        action_url: Option<&'a str>,
        enrollment_token: Option<&'a str>,
    ) -> CredentialResolverFuture<'a, Result<bool, CredentialResolverError>> {
        Box::pin(self.call(
            false,
            move || {
                self.resolver.report_condition(
                    credential_id,
                    record_version,
                    reason,
                    provider_status,
                    action_url,
                    enrollment_token,
                )
            },
            CredentialResolverError::is_transport,
        ))
    }
}

#[derive(Clone)]
pub struct Secrets(
    Arc<dyn Vault>,
    Arc<RelayGrants>,
    /// Whether the service has ended ([`Secrets::service_ended`]).
    Arc<tokio::sync::watch::Sender<bool>>,
);

#[derive(Default)]
struct RelayGrants {
    relay: OnceLock<HostedRelay>,
    active: Mutex<BTreeMap<String, Arc<capability::Capability>>>,
}

impl std::fmt::Debug for Secrets {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Secrets(<redacted>)")
    }
}

pub type Snapshot = BTreeMap<String, ModuleSecret>;

/// The part of a launch's `relay.` value that doesn't need a relay. It shares the value with
/// [`capability::Saved`], because the vault keeps 64 values at most for this module and each
/// on-demand Pi takes its own.
#[derive(serde::Deserialize, serde::Serialize)]
struct StartedWith {
    /// The hash of the holder's secret, which ties the value to this one launch.
    holder: capability::Hash,
    #[serde(default)]
    proxy: Option<Kept>,
}

impl Secrets {
    #[cfg(any(test, feature = "test-support"))]
    pub fn stand_in() -> Self {
        Self::new(Arc::new(memory::Memory::default()))
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn stand_in_for(launches: &[&thalamus_holder::HolderLaunch]) -> Self {
        Self::new(Arc::new(memory::Memory::from_launches(launches)))
    }
    pub(crate) fn new(vault: Arc<dyn Vault>) -> Self {
        Self(vault, Arc::default(), Arc::default())
    }

    #[cfg(test)]
    pub(crate) fn new_instance(&self) -> Self {
        Self::new(self.0.clone())
    }

    /// Secrets kept only in this process. A host the module launches to check something
    /// and then discards (a sign-in plugin update's test server) takes these: its holder
    /// secret has the live host's name, and written to Claustrum it would replace the live
    /// holder's, which the next module start could then no longer adopt.
    pub(crate) fn in_memory() -> Self {
        Self::new(Arc::new(memory::Memory::default()))
    }

    /// Create and persist the control secret before the synchronous holder launch.
    pub async fn launch(
        &self,
        data: &Path,
        image: &Path,
        spec: &thalamus_holder::LaunchSpec,
    ) -> Result<thalamus_holder::client::HolderLaunch, thalamus_holder::LaunchError> {
        self.launch_with_relay(data, image, spec, None, None, None)
            .await
    }

    /// `proxy` are the proxy variables in the host's environment, of which only a digest is
    /// kept ([`Self::started_with`]).
    pub(crate) async fn launch_with_relay(
        &self,
        data: &Path,
        image: &Path,
        spec: &thalamus_holder::LaunchSpec,
        relay: Option<(&HostVault, Vec<Plugin>)>,
        model_paths: Option<crate::model_facts::Paths>,
        proxy: Option<&Variables>,
    ) -> Result<thalamus_holder::client::HolderLaunch, thalamus_holder::LaunchError> {
        use thalamus_holder::{record, LaunchError};
        let path = record::record_path(&thalamus_holder::holders_dir(data), &spec.host_id);
        if let Some(found) = record::read_record(&path)? {
            if let record::Absence::NotProven(roles) = record::absence(&found) {
                return Err(LaunchError::Held(roles));
            }
        }
        let name = holder_name(&spec.host_id);
        if name.len() > 64
            || !name.bytes().all(|byte| {
                byte.is_ascii_lowercase()
                    || byte.is_ascii_digit()
                    || matches!(byte, b'.' | b'_' | b'-')
            })
        {
            return Err(std::io::Error::other("the holder id cannot name a vault secret").into());
        }
        let secret = thalamus_holder::secret::random_hex(32);
        let previous = self.get(&name).await.map_err(|_| {
            std::io::Error::other("the holder secret could not be read from claustrum")
        })?;
        self.put(
            &name,
            secret.as_bytes(),
            previous.map(|value| value.version),
        )
        .await
        .map_err(|_| std::io::Error::other("the holder secret could not be stored in claustrum"))?;
        let (data, image, mut spec) = (data.to_owned(), image.to_owned(), spec.clone());
        let host_id = spec.host_id.clone();
        self.revoke_relay(&host_id);
        let mut relay_provisioned = false;
        let mut proxy = proxy.map(Kept::of);
        if let Some((vault, plugins)) = relay {
            if let Some(relay) = vault.relay() {
                let launch = relay.mint();
                let saved = capability::Saved {
                    bearer: capability::hash(&launch.token),
                    holder: capability::hash(&secret),
                    plugins,
                    proxy: proxy.take(),
                };
                self.store_launch(&host_id, &saved).await.map_err(|_| {
                    std::io::Error::other("the relay capability could not be stored in claustrum")
                })?;
                self.install_relay(&host_id, relay.offer(saved.bearer, saved.plugins));
                launch.install(&mut spec.env);
                relay_provisioned = true;
            }
        }
        if let Some(proxy) = proxy {
            let started_with = StartedWith {
                holder: capability::hash(&secret),
                proxy: Some(proxy),
            };
            if let Err(error) = self.store_launch(&host_id, &started_with).await {
                tracing::warn!(target: "proxy", host = %host_id, %error,
                    "what this program was told of the proxy could not be kept; a changed proxy reaches it at its next start");
            }
        }
        let result = tokio::task::spawn_blocking(move || {
            crate::holder_launch::launch_recording_relay(
                &data,
                &image,
                &spec,
                &secret,
                relay_provisioned,
                model_paths,
            )
        })
        .await
        .map_err(|_| std::io::Error::other("the holder launch task failed"));
        if matches!(result, Ok(Err(_))) {
            self.revoke_relay(&host_id);
        }
        result?
    }

    pub(crate) fn set_relay(&self, relay: HostedRelay) {
        let _ = self.1.relay.set(relay);
    }

    /// What the running host that `record` names was told of the computer's proxy when it was
    /// started. `None` for one that an earlier version of this module started. Asks the vault
    /// once.
    pub(crate) async fn started_with(
        &self,
        record: &thalamus_holder::record::HolderRecord,
    ) -> Result<Option<Kept>, ModuleSecretError> {
        let mut values = Vec::new();
        for name in [holder_name(&record.host_id), relay_name(&record.host_id)] {
            match self.0.get(&name).await {
                Ok(found) => values.push(found.value),
                Err(error) if absent(&error) => return Ok(None),
                Err(error) => return Err(error),
            }
        }
        let holder = capability::hash(values[0].expose());
        let saved = serde_json::from_slice::<StartedWith>(values[1].expose()).ok();
        Ok(saved
            .filter(|saved| capability::equal(&saved.holder, &holder))
            .and_then(|saved| saved.proxy))
    }

    /// Keep `proxy` for the holder `host_id` as a launch does, without a process.
    #[cfg(test)]
    pub(crate) async fn keep_for_test(&self, host_id: &str, proxy: &Variables) {
        let secret = thalamus_holder::secret::random_hex(32);
        let started_with = StartedWith {
            holder: capability::hash(&secret),
            proxy: Some(Kept::of(proxy)),
        };
        let name = holder_name(host_id);
        self.put(&name, secret.as_bytes(), None).await.unwrap();
        self.store_launch(host_id, &started_with).await.unwrap();
    }

    async fn store_launch(
        &self,
        host_id: &str,
        saved: &impl serde::Serialize,
    ) -> Result<(), crate::Error> {
        let name = relay_name(host_id);
        let previous = self.get(&name).await?;
        self.put(
            &name,
            &serde_json::to_vec(saved)?,
            previous.map(|value| value.version),
        )
        .await?;
        Ok(())
    }

    fn install_relay(&self, host_id: &str, grant: Arc<capability::Capability>) {
        if let Some(previous) = self
            .1
            .active
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(host_id.to_owned(), grant)
        {
            previous.revoke();
        }
    }

    pub(crate) fn relay_grant(&self, host_id: &str) -> Option<Arc<capability::Capability>> {
        self.1
            .active
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(host_id)
            .cloned()
    }

    pub(crate) fn revoke_relay(&self, host_id: &str) {
        if let Some(grant) = self
            .1
            .active
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(host_id)
        {
            grant.revoke();
        }
    }

    /// Restore only an authenticated holder's still-running host. Return false if that
    /// launch has no usable saved capability, or None if there is no relay or live host.
    /// An unanswered read proves neither: the attachment can ask again.
    pub(crate) async fn restore_relay(
        &self,
        record: &thalamus_holder::record::HolderRecord,
        holder_secret: &str,
    ) -> Result<Option<bool>, String> {
        let Some(relay) = self.1.relay.get() else {
            return Ok(None);
        };
        if record.stopped
            || !record
                .host
                .as_ref()
                .is_some_and(|host| thalamus_holder::classify::running(&host.identity) == Ok(true))
        {
            return Ok(None);
        }
        if self.relay_grant(&record.host_id).is_some() {
            return Ok(Some(true));
        }
        if !record.relay_provisioned {
            return Ok(Some(false));
        }
        let name = relay_name(&record.host_id);
        let saved = if crate::opencode2::held::is_server(&record.host_id) {
            // The server watcher owns the re-ask. Even one read must end so it can
            // report Unknown and check the holder again.
            match tokio::time::timeout(thalamus_holder::HELLO_WAIT, self.0.get(&name)).await {
                Ok(Ok(value)) => Some(value),
                Ok(Err(error)) if absent(&error) => None,
                Ok(Err(_)) => return Err("the vault refused or couldn't answer".into()),
                Err(_) => return Err("the vault didn't answer in time".into()),
            }
        } else {
            self.get(&name).await.map_err(|error| error.to_string())?
        };
        let Some(saved) = matching_relay(record, saved.as_ref(), holder_secret.as_bytes()) else {
            return Ok(Some(false));
        };
        let mut active = self.1.active.lock().unwrap_or_else(|p| p.into_inner());
        active
            .entry(record.host_id.clone())
            .or_insert_with(|| relay.offer(saved.bearer, saved.plugins));
        Ok(Some(true))
    }

    pub(crate) async fn delete_holder(&self, host_id: &str) -> Result<(), crate::Error> {
        self.revoke_relay(host_id);
        self.delete(&relay_name(host_id)).await?;
        self.delete(&holder_name(host_id)).await
    }

    pub async fn credentials(
        &self,
        record: &thalamus_holder::record::HolderRecord,
    ) -> Result<thalamus_holder::client::Credentials, crate::Error> {
        let secret = self.get(&holder_name(&record.host_id)).await?;
        Ok(thalamus_holder::client::Credentials::of(
            secret
                .as_ref()
                .map(|secret| secret.value.expose().as_slice()),
            record,
        )?)
    }

    /// Read before compatibility checks or opening the store: holders must remain
    /// untouched while the vault is unavailable. The keys of a host proven gone aren't
    /// asked for: nothing reads them again, and a damaged one must not hold up the start.
    pub(crate) async fn snapshot(
        &self,
        root: &Path,
        wait: &mut VaultWait<'_>,
    ) -> Result<Snapshot, crate::Error> {
        let mut names = Vec::new();
        let dir = thalamus_holder::holders_dir(root);
        let unreadable = |error| format!("the folder {} can't be read: {error}", dir.display());
        match std::fs::read_dir(&dir) {
            Ok(entries) => {
                for entry in entries {
                    let path = entry.map_err(unreadable)?.path();
                    if path
                        .extension()
                        .is_some_and(|extension| extension == "json")
                    {
                        if let Ok(Some(record)) = thalamus_holder::record::read_record(&path) {
                            if absence(&record) == Absence::Gone {
                                continue;
                            }
                            names.push(holder_name(&record.host_id));
                            if record.relay_provisioned {
                                names.push(relay_name(&record.host_id));
                            }
                        }
                    }
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(unreadable(error).into()),
        }
        let asking = async {
            loop {
                match self.read_snapshot(&names).await {
                    Err((_, error)) if retryable(&error) => tokio::time::sleep(BACKOFF).await,
                    answered => return answered,
                }
            }
        };
        let snapshot = wait
            .during(asking)
            .await
            .map_err(|(what, error)| format!("the Credential Vault can't give {what}: {error}"))?;
        wait.answered();
        Ok(snapshot)
    }

    /// The secrets in `names` that the vault has, or what it didn't give and its answer.
    async fn read_snapshot(
        &self,
        names: &[String],
    ) -> Result<Snapshot, (String, Box<ModuleSecretError>)> {
        self.0
            .list()
            .await
            .map_err(|error| ("its list of keys".into(), Box::new(error)))?;
        let mut snapshot = Snapshot::new();
        for name in names {
            match self.0.get(name).await {
                Ok(secret) => {
                    snapshot.insert(name.clone(), secret);
                }
                Err(error) if absent(&error) => {}
                Err(error) => return Err((format!("the key {name}"), Box::new(error))),
            }
        }
        Ok(snapshot)
    }

    pub(crate) async fn get(&self, name: &str) -> Result<Option<ModuleSecret>, crate::Error> {
        loop {
            match self.0.get(name).await {
                Ok(secret) => return Ok(Some(secret)),
                Err(error) if absent(&error) => return Ok(None),
                Err(error) if retryable(&error) => tokio::time::sleep(BACKOFF).await,
                Err(_) => return Err("claustrum module secret read refused".into()),
            }
        }
    }

    /// Reconcile a lost reply by reading, never by blindly replaying a write.
    pub(crate) async fn put(
        &self,
        name: &str,
        value: &[u8],
        version: Option<u64>,
    ) -> Result<u64, crate::Error> {
        loop {
            match self.0.put(name, Secret::new(value.to_vec()), version).await {
                Ok(written) => return Ok(written.version),
                Err(error) if retryable(&error) => {
                    tokio::time::sleep(BACKOFF).await;
                    if let Some(found) = self.get(name).await? {
                        if found.value.expose() == value {
                            return Ok(found.version);
                        }
                        if Some(found.version) != version {
                            return Err("claustrum module secret changed during write".into());
                        }
                    } else if version.is_some() {
                        return Err("claustrum module secret disappeared during write".into());
                    }
                }
                Err(_) => return Err("claustrum module secret write refused".into()),
            }
        }
    }

    /// The service has ended, and with it the way to the vault. A stop would otherwise spend all
    /// its time on deletions that nobody answers any more.
    pub(crate) fn service_ended(&self) {
        self.2.send_replace(true);
    }

    pub(crate) async fn delete(&self, name: &str) -> Result<(), crate::Error> {
        let mut ended = self.2.subscribe();
        tokio::select! {
            biased;
            _ = ended.wait_for(|ended| *ended) => Err("the service has ended".into()),
            deleted = self.delete_answered(name) => deleted,
        }
    }

    async fn delete_answered(&self, name: &str) -> Result<(), crate::Error> {
        while let Some(found) = self.get(name).await? {
            match self.0.delete(name, Some(found.version)).await {
                Ok(()) => return Ok(()),
                Err(error) if absent(&error) => return Ok(()),
                Err(error) if retryable(&error) => tokio::time::sleep(BACKOFF).await,
                Err(_) => return Err("claustrum module secret deletion refused".into()),
            }
        }
        Ok(())
    }

    /// After preflight passes, discard secrets of recorded processes proven gone. They are
    /// deleted unread, since a damaged one can't be read. One that can't be deleted now
    /// harms nothing and waits for the next start.
    pub(crate) async fn prune_gone(&self, root: &Path) {
        let Ok(entries) = std::fs::read_dir(thalamus_holder::holders_dir(root)) else {
            return;
        };
        let mut gone = std::collections::BTreeSet::new();
        for path in entries.flatten().map(|entry| entry.path()) {
            if path.extension().is_none_or(|extension| extension != "json") {
                continue;
            }
            if let Ok(Some(found)) = thalamus_holder::record::read_record(&path) {
                if absence(&found) == Absence::Gone {
                    self.revoke_relay(&found.host_id);
                    gone.extend([relay_name(&found.host_id), holder_name(&found.host_id)]);
                }
            }
        }
        if gone.is_empty() {
            return;
        }
        let deleted = async {
            for secret in self.0.list().await? {
                if gone.contains(&secret.name) {
                    match self.0.delete(&secret.name, Some(secret.version)).await {
                        Err(error) if !absent(&error) => return Err(error),
                        _ => {}
                    }
                }
            }
            Ok::<_, ModuleSecretError>(())
        };
        if let Err(error) = deleted.await {
            tracing::warn!(target: "lifecycle", %error,
                "the vault kept the keys of hosts that are gone; the next start deletes them");
        }
    }
}

fn matching_relay(
    record: &thalamus_holder::record::HolderRecord,
    saved: Option<&ModuleSecret>,
    holder_secret: &[u8],
) -> Option<capability::Saved> {
    if !record.relay_provisioned {
        return None;
    }
    let saved: capability::Saved = serde_json::from_slice(saved?.value.expose()).ok()?;
    capability::equal(&saved.holder, &capability::hash(holder_secret)).then_some(saved)
}

pub(crate) fn has_saved_relay(
    snapshot: &Snapshot,
    record: &thalamus_holder::record::HolderRecord,
) -> bool {
    let Some(holder) = snapshot.get(&holder_name(&record.host_id)) else {
        return false;
    };
    matching_relay(
        record,
        snapshot.get(&relay_name(&record.host_id)),
        holder.value.expose(),
    )
    .is_some()
}

pub(crate) async fn connect(
    connection_file: &Path,
    wait: &mut VaultWait<'_>,
    upgrade: Arc<Upgrade>,
) -> (Secrets, Arc<dyn CredentialResolver>) {
    let connecting = async {
        loop {
            if let Ok(consumer) =
                subc_client_rs::SubcConsumer::connect(connection_file, Default::default()).await
            {
                return consumer;
            }
            tokio::time::sleep(BACKOFF).await;
        }
    };
    let resolver = Arc::new(LiveVault {
        resolver: ClaustrumCredentialResolver::with_consumer(Arc::new(
            wait.during(connecting).await,
        )),
        upgrade,
    });
    (Secrets::new(resolver.clone()), resolver)
}

pub(crate) fn holder_name(host_id: &str) -> String {
    format!("holder.{host_id}")
}

pub(crate) fn relay_name(host_id: &str) -> String {
    format!("relay.{host_id}")
}

#[cfg(any(test, feature = "test-support"))]
pub fn snapshot_for(launches: &[&thalamus_holder::HolderLaunch]) -> Snapshot {
    launches
        .iter()
        .map(|launch| {
            let name = holder_name(&launch.record.host_id);
            (
                name.clone(),
                ModuleSecret {
                    name,
                    version: 1,
                    protected: false,
                    value: Secret::new(launch.credentials.secret.as_bytes().to_vec()),
                },
            )
        })
        .collect()
}

fn absent(error: &ModuleSecretError) -> bool {
    matches!(error, ModuleSecretError::Other(error) if error.class == CredentialErrorClass::CredentialAbsent)
}

fn retryable(error: &ModuleSecretError) -> bool {
    matches!(error, ModuleSecretError::Other(error)
        if error.retryable() || error.is_transport()
            || matches!(error.code(), "unknown_module" | "unknown_method"))
}

/// Remove the old secret files; older builds must not recover their contents on rollback.
pub(crate) fn remove_legacy_files(root: &Path) -> Result<(), crate::Error> {
    let dir = thalamus_holder::holders_dir(root);
    let unreadable = |error| format!("the folder {} can't be read: {error}", dir.display());
    match std::fs::read_dir(&dir) {
        Ok(entries) => {
            for entry in entries {
                let path = entry.map_err(unreadable)?.path();
                if path
                    .extension()
                    .is_some_and(|extension| extension == "secret")
                {
                    remove_if_present(&path)?;
                }
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(unreadable(error).into()),
    }
    remove_if_present(&root.join("vault-relay/token"))?;
    remove_if_present(&root.join("pi-heads.json"))
}

fn remove_if_present(path: &Path) -> Result<(), crate::Error> {
    match std::fs::remove_file(path) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
            Err(format!("the old file {} can't be deleted: {error}", path.display()).into())
        }
        _ => Ok(()),
    }
}
#[async_trait::async_trait]
impl thalamus_holder::attached::AttachmentSecrets for Secrets {
    async fn credentials(
        &self,
        record: &thalamus_holder::record::HolderRecord,
    ) -> Result<thalamus_holder::client::Credentials, String> {
        self.credentials(record)
            .await
            .map_err(|error| error.to_string())
    }

    async fn delete_holder(&self, host_id: &str) -> bool {
        self.delete_holder(host_id).await.is_ok()
    }

    async fn restore_relay(
        &self,
        record: &thalamus_holder::record::HolderRecord,
        secret: &str,
    ) -> Result<Option<bool>, String> {
        self.restore_relay(record, secret).await
    }

    fn relay_revocation(&self, host_id: &str) -> Option<Box<dyn Fn() + Send>> {
        self.relay_grant(host_id)
            .map(|grant| Box::new(move || grant.revoke()) as _)
    }

    fn revoke_relay(&self, host_id: &str) {
        self.revoke_relay(host_id);
    }
}
