use serde_json::{json, Value};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    RwLock,
};
use subc_protocol::session::HealthStatus;

#[derive(Clone)]
struct Readiness {
    store: Option<String>,
    lease: Option<String>,
    migration: Option<String>,
    outbox: Option<String>,
}

pub struct Health {
    control: AtomicBool,
    readiness: RwLock<Readiness>,
}

impl Default for Health {
    fn default() -> Self {
        Self {
            control: AtomicBool::new(false),
            readiness: RwLock::new(Readiness {
                store: Some("store not opened".into()),
                lease: Some("writer lease not acquired".into()),
                migration: Some("ledger migrations not ready".into()),
                outbox: None,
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
    pub fn report(&self) -> (HealthStatus, Option<String>, Value) {
        let r = self.readiness.read().unwrap_or_else(|p| p.into_inner());
        let control = (!self.control.load(Ordering::Relaxed))
            .then_some("daemon control disconnected".to_string());
        let detail = [&r.store, &r.lease, &r.migration, &control, &r.outbox]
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
            "control":component(&control),"receipt_outbox":component(&r.outbox)
        }});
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
