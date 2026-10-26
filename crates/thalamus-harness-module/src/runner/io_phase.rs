use super::{session_lock::SessionGuard, Runner};
use serde_json::{json, Value};

#[derive(Debug, PartialEq)]
struct Version {
    session: Value,
    transport: u64,
    entries: u64,
    cursor: String,
    compaction: Option<Value>,
    applied: Option<Value>,
}

enum Scope {
    Window,
    Setup,
    Host,
}

#[derive(Debug)]
pub(super) struct Stale;
impl std::fmt::Display for Stale {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("session changed during external I/O")
    }
}
impl std::error::Error for Stale {}

pub(super) fn stale(error: &crate::Error) -> bool {
    error.downcast_ref::<Stale>().is_some()
}

impl Runner {
    fn io_version(&self, reference: &str) -> Result<Version, crate::Error> {
        let (session, transport, entries, retired) = self.store.snapshot(reference, |tx| {
            let row = tx.session::<Value>()?.unwrap_or(Value::Null);
            let retired = !row["expired_at"].is_null();
            // A retained tombstone names the erased lineage until fresh admission.
            // Its content catalog and compaction state no longer belong to a window.
            let entries = match row["lineage"].as_str() {
                Some(lineage) if !retired => tx.entry_catalog(lineage)?.entry_count,
                _ => 0,
            };
            let session = json!({"lineage":row["lineage"],"lineage_no":row["lineage_no"],
                "host":row["host"],"parked":row["parked"],"expired_at":row["expired_at"],
                "ended_reason":row["ended_reason"],
                "render_tags":row["render_tags"]});
            Ok((session, tx.transport()?.0, entries, retired))
        })?;
        let service = if retired { None } else { self.compaction() };
        Ok(Version {
            session,
            transport,
            entries,
            cursor: format!("{:?}", self.store.last_cursor(reference)?),
            compaction: service
                .as_ref()
                .map(|service| service.version_state(reference))
                .transpose()?,
            applied: service
                .as_ref()
                .map(|service| {
                    service
                        .engine(reference)
                        .map(|engine| json!(engine.applied()))
                })
                .transpose()?,
        })
    }

    /// External work runs without the mutation guard. Its answer is usable only
    /// while the lineage, window and durable progress still match its snapshot.
    pub(super) async fn session_io<T>(
        &self,
        reference: &str,
        guard: &mut Option<SessionGuard>,
        work: impl std::future::Future<Output = T>,
    ) -> Result<T, crate::Error> {
        self.session_io_check(reference, guard, work, Scope::Window)
            .await
    }

    pub(super) async fn session_io_identity<T>(
        &self,
        reference: &str,
        guard: &mut Option<SessionGuard>,
        work: impl std::future::Future<Output = T>,
    ) -> Result<T, crate::Error> {
        self.session_io_check(reference, guard, work, Scope::Setup)
            .await
    }

    /// Host policy reads do not depend on a rendered view or its publication
    /// progress. Their target must still be the same live session when they finish.
    pub(super) async fn session_io_host<T>(
        &self,
        reference: &str,
        guard: &mut Option<SessionGuard>,
        work: impl std::future::Future<Output = T>,
    ) -> Result<T, crate::Error> {
        self.session_io_check(reference, guard, work, Scope::Host)
            .await
    }

    async fn session_io_check<T>(
        &self,
        reference: &str,
        guard: &mut Option<SessionGuard>,
        work: impl std::future::Future<Output = T>,
        scope: Scope,
    ) -> Result<T, crate::Error> {
        assert!(
            guard.is_some(),
            "session I/O must start from a guarded snapshot"
        );
        let before = self.io_version(reference)?;
        drop(guard.take());
        let value = work.await;
        *guard = Some(self.lock(reference).await);
        let after = self.io_version(reference)?;
        let changed = match scope {
            Scope::Window => after != before,
            Scope::Setup => after.session != before.session || after.applied != before.applied,
            Scope::Host => after.session != before.session,
        };
        if changed {
            return Err(Box::new(Stale));
        }
        Ok(value)
    }
}
