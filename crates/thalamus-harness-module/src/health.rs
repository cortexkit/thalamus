use serde_json::{json, Value};
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    RwLock,
};
use subc_protocol::session::HealthStatus;

#[derive(Clone)]
struct Readiness {
    store: Option<String>,
    lease: Option<String>,
    migration: Option<String>,
    outbox: Option<String>,
    host: Option<String>,
    bridge: Option<String>,
    observation: Option<String>,
    host_errors: std::collections::BTreeMap<String, String>,
    bridge_errors: std::collections::BTreeMap<String, String>,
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
                lease: Some("writer lease not acquired".into()),
                migration: Some("ledger migrations not ready".into()),
                outbox: None,
                host: None,
                bridge: None,
                observation: None,
                host_errors: Default::default(),
                bridge_errors: Default::default(),
            }),
        }
    }
}

impl Health {
    pub fn connected(&self, connected: bool) {
        self.control.store(connected, Ordering::Relaxed);
    }
    pub fn storage(&self, error: Option<String>) {
        let mut readiness = self.readiness.write().unwrap_or_else(|p| p.into_inner());
        readiness.store = error.clone();
        readiness.lease = error.clone();
        readiness.migration = error;
    }
    pub fn lease(&self, error: Option<String>) {
        self.readiness
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .lease = error;
    }
    pub fn outbox(&self, error: Option<String>) {
        self.readiness
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .outbox = error;
    }
    pub fn host(&self, error: Option<String>) {
        self.readiness
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .host = error;
    }
    pub fn bridge(&self, error: Option<String>) {
        self.readiness
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .bridge = error;
    }
    pub fn host_for(&self, caller: &str, error: Option<String>) {
        let mut r = self.readiness.write().unwrap_or_else(|p| p.into_inner());
        if let Some(error) = error {
            r.host_errors.insert(caller.to_owned(), error);
        } else {
            r.host_errors.remove(caller);
        }
        r.host = r.host_errors.values().next().cloned();
    }
    pub fn bridge_for(&self, caller: &str, error: Option<String>) {
        let mut r = self.readiness.write().unwrap_or_else(|p| p.into_inner());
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
            self.readiness
                .write()
                .unwrap_or_else(|p| p.into_inner())
                .observation = error;
        }
    }
    pub fn observed(&self) {
        self.observed.fetch_add(1, Ordering::Relaxed);
    }
    pub fn report(&self) -> (HealthStatus, Option<String>, Value) {
        let r = self.readiness.read().unwrap_or_else(|p| p.into_inner());
        let control = (!self.control.load(Ordering::Relaxed))
            .then_some("daemon control disconnected".to_string());
        let detail = [
            &r.store,
            &r.lease,
            &r.migration,
            &control,
            &r.outbox,
            &r.host,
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
        let metrics = json!({"reason":detail,"components":{
            "store":component(&r.store),"lease":component(&r.lease),"migration":component(&r.migration),
            "control":component(&control),"receipt_outbox":component(&r.outbox),
            "host_readiness":component(&r.host),"bridge_handshake":component(&r.bridge),
            "observation_quality":component(&r.observation)
        },"observations":self.observed.load(Ordering::Relaxed)});
        (status, detail, metrics)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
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
