use serde_json::{json, Value};
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    RwLock, Weak,
};
use subc_protocol::session::HealthStatus;

#[derive(Clone)]
struct Readiness {
    store: Option<String>,
    /// Why the startup write of the backup catalog failed. Reported beside the other
    /// components but deliberately kept out of the aggregate verdict: a module that
    /// cannot write the file still serves, and a degraded report can drive a restart
    /// that would cut off live sessions.
    catalog: Option<String>,
    lease: Option<String>,
    migration: Option<String>,
    outbox: Option<String>,
    host: Option<String>,
    bridge: Option<String>,
    observation: Option<String>,
    host_errors: std::collections::BTreeMap<String, String>,
    bridge_errors: std::collections::BTreeMap<String, String>,
    magic_context_configured: bool,
    magic_context_config_wired: bool,
    magic_context_ready: bool,
    magic_context_last_failure: Option<String>,
    magic_context_versions: Option<(u64, u64)>,
    magic_context_kind: Option<String>,
    native_tools_configured: bool,
    native_sessions: std::collections::BTreeMap<String, Value>,
    sessions: std::collections::BTreeMap<String, Value>,
    mc_relays: std::collections::BTreeMap<String, Weak<crate::mc_relay::Diagnostics>>,
    session_events: Option<Weak<crate::session_events::Publisher>>,
}

pub struct Health {
    control: AtomicBool,
    observed: AtomicU64,
    readiness: RwLock<Readiness>,
}

impl Default for Health {
    fn default() -> Self {
        Self {
            control: AtomicBool::new(false),
            observed: AtomicU64::new(0),
            readiness: RwLock::new(Readiness {
                store: Some("store not opened".into()),
                catalog: None,
                lease: Some("writer lease not acquired".into()),
                migration: Some("ledger migrations not ready".into()),
                outbox: None,
                host: None,
                bridge: None,
                observation: None,
                host_errors: Default::default(),
                bridge_errors: Default::default(),
                magic_context_configured: false,
                magic_context_config_wired: false,
                magic_context_ready: false,
                magic_context_last_failure: None,
                magic_context_versions: None,
                magic_context_kind: None,
                native_tools_configured: false,
                native_sessions: Default::default(),
                sessions: Default::default(),
                mc_relays: Default::default(),
                session_events: None,
            }),
        }
    }
}

impl Health {
    pub fn session_events(&self, publisher: &std::sync::Arc<crate::session_events::Publisher>) {
        self.readiness
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .session_events = Some(std::sync::Arc::downgrade(publisher));
    }
    pub fn session_for(&self, caller: &str, facts: Value) {
        let mut r = self.readiness.write().unwrap_or_else(|p| p.into_inner());
        if !r.sessions.contains_key(caller) {
            tracing::info!(target: "host", reason = "host_start", "harness host session started");
        }
        r.sessions.insert(caller.into(), facts);
    }
    pub fn session_closed(&self, caller: &str) {
        let mut r = self.readiness.write().unwrap_or_else(|p| p.into_inner());
        if r.sessions.remove(caller).is_some() {
            tracing::info!(target: "host", reason = "host_stop", "harness host session stopped");
        }
        r.mc_relays.remove(caller);
    }
    pub fn mc_relay_for(
        &self,
        caller: &str,
        diagnostics: &std::sync::Arc<crate::mc_relay::Diagnostics>,
    ) {
        self.readiness
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .mc_relays
            .insert(caller.into(), std::sync::Arc::downgrade(diagnostics));
    }
    pub fn native_tools_configured(&self, configured: bool) {
        self.readiness
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .native_tools_configured = configured;
    }
    pub fn native_tools_for(&self, caller: &str, offered: bool, reason: Option<&str>) {
        self.readiness
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .native_sessions
            .insert(caller.into(), json!({"offered":offered,"reason":reason}));
    }
    pub fn native_tools_closed(&self, caller: &str) {
        self.readiness
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .native_sessions
            .remove(caller);
    }
    pub fn magic_context_kind(&self, kind: &str) {
        self.readiness
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .magic_context_kind = Some(kind.into());
    }
    pub fn magic_context_ready(&self, ready: bool) {
        let mut r = self.readiness.write().unwrap_or_else(|p| p.into_inner());
        crate::logging::transition("magic_context", r.magic_context_ready, ready);
        r.magic_context_ready = ready;
    }
    pub fn magic_context_configured(&self, configured: bool, config_wired: bool) {
        let mut r = self.readiness.write().unwrap_or_else(|p| p.into_inner());
        r.magic_context_configured = configured;
        r.magic_context_config_wired = configured && config_wired;
        if configured {
            tracing::info!(target: "health", component = "magic_context", configured, config_wired, reason = "magic_context_configured", "Magic Context configuration readiness");
            r.magic_context_last_failure = Some(
                if config_wired {
                    "magic_context_adapter_seams_unavailable"
                } else {
                    "magic_context_config_path_unwired"
                }
                .into(),
            );
        }
    }
    pub fn magic_context_failure(&self, code: &str) {
        // The plugin supplies a free-form code, which can contain launch secrets.
        tracing::warn!(target: "health", reason = "magic_context_failure", "Magic Context readiness failed");
        let mut r = self.readiness.write().unwrap_or_else(|p| p.into_inner());
        r.magic_context_last_failure = Some(code.into());
        r.magic_context_versions = None;
    }
    pub fn magic_context_store_mismatch(&self, found: u64, expected: u64) {
        let mut r = self.readiness.write().unwrap_or_else(|p| p.into_inner());
        crate::logging::transition("magic_context", r.magic_context_ready, false);
        tracing::warn!(target: "health", reason = "store_version_mismatch", found, expected, "Magic Context store version mismatch");
        r.magic_context_ready = false;
        r.magic_context_last_failure = Some("store_version_mismatch".into());
        r.magic_context_versions = Some((found, expected));
    }
    pub fn connected(&self, connected: bool) {
        let old = self.control.swap(connected, Ordering::Relaxed);
        crate::logging::transition("control", old, connected);
    }
    pub fn storage(&self, error: Option<String>) {
        let mut readiness = self.readiness.write().unwrap_or_else(|p| p.into_inner());
        log_error_change("store", &readiness.store, &error);
        readiness.store = error.clone();
        readiness.lease = error.clone();
        readiness.migration = error;
    }
    pub fn lease(&self, error: Option<String>) {
        let mut r = self.readiness.write().unwrap_or_else(|p| p.into_inner());
        log_error_change("lease", &r.lease, &error);
        r.lease = error;
    }
    pub fn outbox(&self, error: Option<String>) {
        let mut r = self.readiness.write().unwrap_or_else(|p| p.into_inner());
        log_error_change("receipt_outbox", &r.outbox, &error);
        r.outbox = error;
    }
    /// Record why the backup catalog could not be written, or `None` when it holds the
    /// pinned bytes.
    ///
    /// Logged like any other component failure and exposed in the component detail, but
    /// never part of the aggregate verdict: the module is serving, and what a failed
    /// write costs is a backup that will not contain the store.
    pub fn engram_catalog(&self, error: Option<String>) {
        let mut r = self.readiness.write().unwrap_or_else(|p| p.into_inner());
        log_error_change("engram_catalog", &r.catalog, &error);
        r.catalog = error;
    }
    pub fn host(&self, error: Option<String>) {
        let mut r = self.readiness.write().unwrap_or_else(|p| p.into_inner());
        log_error_change("host_readiness", &r.host, &error);
        r.host = error;
    }
    pub fn bridge(&self, error: Option<String>) {
        let mut r = self.readiness.write().unwrap_or_else(|p| p.into_inner());
        log_error_change("bridge_handshake", &r.bridge, &error);
        r.bridge = error;
    }
    pub fn host_for(&self, caller: &str, error: Option<String>) {
        let mut r = self.readiness.write().unwrap_or_else(|p| p.into_inner());
        log_error_change(
            "host_readiness",
            &r.host_errors.get(caller).cloned(),
            &error,
        );
        if let Some(error) = error {
            r.host_errors.insert(caller.to_owned(), error);
        } else {
            r.host_errors.remove(caller);
        }
        r.host = r.host_errors.values().next().cloned();
    }
    pub fn bridge_for(&self, caller: &str, error: Option<String>) {
        let mut r = self.readiness.write().unwrap_or_else(|p| p.into_inner());
        log_error_change(
            "bridge_handshake",
            &r.bridge_errors.get(caller).cloned(),
            &error,
        );
        if let Some(error) = error {
            r.bridge_errors.insert(caller.to_owned(), error);
        } else {
            r.bridge_errors.remove(caller);
        }
        r.bridge = r.bridge_errors.values().next().cloned();
    }
    pub fn observation(&self, error: Option<String>) {
        // Loss is cumulative for a launch; later successful delivery cannot repair missing events.
        if error.is_some() {
            let mut r = self.readiness.write().unwrap_or_else(|p| p.into_inner());
            log_error_change("observation_quality", &r.observation, &error);
            r.observation = error;
        }
    }
    pub fn observed(&self) {
        self.observed.fetch_add(1, Ordering::Relaxed);
    }
    pub fn report(&self) -> (HealthStatus, Option<String>, Value) {
        let r = self.readiness.read().unwrap_or_else(|p| p.into_inner());
        let control = (!self.control.load(Ordering::Relaxed))
            .then_some("daemon control disconnected".to_string());
        let mc_failure = (r.magic_context_configured && !r.magic_context_ready)
            .then(|| {
                if r.magic_context_last_failure.as_deref() == Some("store_version_mismatch") {
                    Some("Magic Context not ready (store version mismatch)".to_string())
                } else {
                    r.magic_context_last_failure.clone()
                }
            })
            .flatten();
        let detail = [
            &r.store,
            &r.lease,
            &r.migration,
            &control,
            &r.outbox,
            &r.host,
            &mc_failure,
            &r.bridge,
            &r.observation,
        ]
        .into_iter()
        .find_map(|e| e.clone());
        let status = if detail.is_some() {
            HealthStatus::Degraded
        } else {
            HealthStatus::Ok
        };
        let component = |error: &Option<String>| json!({"ready":error.is_none(), "reason":error});
        // Report the reason separately from the aggregate so operators can see
        // which independent component needs repair without expanding every metric.
        let mut metrics = json!({"reason":detail,"components":{
            "store":component(&r.store),"lease":component(&r.lease),"migration":component(&r.migration),
            "engram_catalog":component(&r.catalog),
            "control":component(&control),"receipt_outbox":component(&r.outbox),
            "host_readiness":component(&r.host),"bridge_handshake":component(&r.bridge),
            "observation_quality":component(&r.observation),
            "magic_context":{"configured":r.magic_context_configured,"ready":r.magic_context_configured && r.magic_context_ready,"config_path_wired":r.magic_context_config_wired,"reason":mc_failure,"last_failure":r.magic_context_last_failure,"last_kind":r.magic_context_kind,"version_mismatch":r.magic_context_versions.map(|(found, expected)| json!({"found":found,"expected":expected}))}
        },"sessions":r.sessions,"observations":self.observed.load(Ordering::Relaxed)});
        if r.native_tools_configured {
            metrics["components"]["native_tools"] = json!({"configured":true,"offered":r.native_sessions.values().any(|s| s["offered"] == true),"sessions":r.native_sessions});
        }
        if let Some(publisher) = r.session_events.as_ref().and_then(Weak::upgrade) {
            metrics["components"]["session_events"] = publisher.snapshot();
        }
        let relays: std::collections::BTreeMap<_, _> = r
            .mc_relays
            .iter()
            .filter_map(|(caller, diagnostics)| {
                diagnostics.upgrade().map(|d| (caller, d.snapshot()))
            })
            .collect();
        if !relays.is_empty() {
            metrics["components"]["mc_relay"] = json!({"sessions":relays});
        }
        (status, detail, metrics)
    }
}

fn log_error_change(component: &'static str, old: &Option<String>, new: &Option<String>) {
    crate::logging::transition(component, old.is_none(), new.is_none());
    if old != new && new.is_some() {
        // Storage and host errors can include paths, arguments and captured child output.
        tracing::warn!(target: "health", component, reason = "component_unavailable", "harness component failed");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn magic_context_health_distinguishes_configuration_readiness_and_last_failure() {
        let health = Health::default();
        health.storage(None);
        health.connected(true);
        assert_eq!(
            health.report().2["components"]["magic_context"]["configured"],
            false
        );
        health.magic_context_configured(true, false);
        assert_eq!(
            health.report().1.as_deref(),
            Some("magic_context_config_path_unwired")
        );
        health.magic_context_configured(true, true);
        health.magic_context_ready(true);
        assert_eq!(health.report().0, HealthStatus::Ok);
        health.magic_context_failure("magic_context_step_failed");
        health.magic_context_ready(false);
        assert_eq!(health.report().0, HealthStatus::Degraded);
        health.magic_context_ready(true);
        let (_, _, metrics) = health.report();
        assert_eq!(
            metrics["components"]["magic_context"]["config_path_wired"],
            true
        );
        assert_eq!(
            metrics["components"]["magic_context"]["last_failure"],
            "magic_context_step_failed"
        );
    }
    #[test]
    fn health_separates_components_and_never_fails() {
        let health = Health::default();
        health.storage(None);
        health.connected(true);
        assert_eq!(health.report().0, HealthStatus::Ok);
        health.outbox(Some("callback 4: conflicting_receipt".into()));
        assert_eq!(health.report().0, HealthStatus::Degraded);
        assert!(health.report().1.unwrap().starts_with("callback 4"));
        health.lease(Some("writer lease lost".into()));
        assert_eq!(health.report().1.as_deref(), Some("writer lease lost"));
        assert_eq!(health.report().2["components"]["store"]["ready"], true);
        assert_eq!(health.report().2["components"]["lease"]["ready"], false);
        health.lease(None);
        health.outbox(None);
        health.connected(false);
        assert_eq!(health.report().0, HealthStatus::Degraded);
        assert_eq!(
            health.report().1.as_deref(),
            Some("daemon control disconnected")
        );
        health.storage(Some("schema ahead".into()));
        assert_eq!(health.report().1.as_deref(), Some("schema ahead"));
    }
}
