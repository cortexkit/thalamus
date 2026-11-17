use super::{session_lock::SessionGuard, Runner};
use serde_json::{json, Value};

/// The members of a session record the check below compares. Selecting only these
/// avoids copying and scanning the large plan-change payload around every host call.
#[derive(serde::Deserialize, Default, Debug, PartialEq)]
#[serde(default)]
struct IoMembers {
    lineage: Value,
    lineage_no: Value,
    host: Value,
    parked: Value,
    expired_at: Value,
    ended_reason: Value,
    render_tags: Value,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runner::{stand_in, tests_sweep_cost};
    use serde_json::json;

    #[tokio::test]
    async fn io_identity_projects_the_same_members_without_the_large_change_payload() {
        let rig = stand_in::fixture();
        let owner = stand_in::owner();
        rig.call(
            &owner,
            "session.send",
            crate::runner::tests::send("hello", "first"),
        )
        .await
        .unwrap();
        let reference = owner.session_ref().unwrap();
        rig.handover_finished(&reference).await;
        let mut session = rig.runner.session(&reference).unwrap().unwrap();
        session.lineage_no = (1_u64 << 53) + 1;
        tests_sweep_cost::large_change(&mut session, 24);
        rig.runner
            .store
            .write(&reference, |tx| tx.put_session(&session, rig.runner.now()))
            .unwrap();
        let full: IoMembers = serde_json::from_value(json!(&session)).unwrap();
        let (projected, bytes) = tests_sweep_cost::decoded_bytes(|| {
            rig.runner
                .store
                .snapshot(&reference, |tx| {
                    tx.session_projection::<IoMembers>(&[
                        "$.lineage",
                        "$.lineage_no",
                        "$.host",
                        "$.parked",
                        "$.expired_at",
                        "$.ended_reason",
                        "$.render_tags",
                    ])
                })
                .unwrap()
                .unwrap()
        });
        assert_eq!(projected, full);
        assert!(
            bytes < 1024,
            "identity decoded {bytes} bytes of unrelated state"
        );
        let (version, bytes) =
            tests_sweep_cost::decoded_bytes(|| rig.runner.io_version(&reference).unwrap());
        assert_eq!(
            version.session,
            json!({
                "lineage": full.lineage, "lineage_no": full.lineage_no, "host": full.host,
                "parked": full.parked, "expired_at": full.expired_at,
                "ended_reason": full.ended_reason, "render_tags": full.render_tags,
            })
        );
        assert!(
            bytes < 1024,
            "I/O check decoded {bytes} bytes of unrelated state"
        );
        assert_eq!(
            json!(rig.runner.session(&reference).unwrap().unwrap()),
            json!(session),
            "a projection must not replace the stored change state"
        );
    }
}

#[derive(Debug, PartialEq)]
struct Version {
    session: Value,
    transport: u64,
    entries: u64,
    cursor: String,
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

/// Whether `refusal` is a [`Stale`] error turned into a refusal (`Refusal::from`): a
/// transient refusal naming the session changing while its lock was released.
pub(super) fn stale_refusal(refusal: &super::Refusal) -> bool {
    *refusal == super::Refusal::from(Box::new(Stale) as crate::Error)
}

/// For tests: per session, how many times the runner released the session's lock to
/// wait on work outside it ([`Runner::session_io`] and its variants).
#[cfg(test)]
static IO_WAITS: std::sync::Mutex<std::collections::BTreeMap<String, u64>> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());

/// How many times the runner released `reference`'s lock to wait on outside work.
#[cfg(test)]
pub(super) fn io_waits(reference: &str) -> u64 {
    IO_WAITS
        .lock()
        .unwrap()
        .get(reference)
        .copied()
        .unwrap_or(0)
}

impl Runner {
    fn io_version(&self, reference: &str) -> Result<Version, crate::Error> {
        let (session, transport, entries, _) = self.store.snapshot(reference, |tx| {
            let row = tx
                .session_projection::<IoMembers>(&[
                    "$.lineage",
                    "$.lineage_no",
                    "$.host",
                    "$.parked",
                    "$.expired_at",
                    "$.ended_reason",
                    "$.render_tags",
                ])?
                .unwrap_or_default();
            let retired = !row.expired_at.is_null();
            // A retained tombstone names the erased lineage until fresh admission.
            // Its content catalog and compaction state no longer belong to a window.
            let entries = match row.lineage.as_str() {
                Some(lineage) if !retired => tx.entry_catalog(lineage)?.end,
                _ => 0,
            };
            let session = json!({"lineage":row.lineage,"lineage_no":row.lineage_no,
                "host":row.host,"parked":row.parked,"expired_at":row.expired_at,
                "ended_reason":row.ended_reason,
                "render_tags":row.render_tags});
            Ok((session, tx.transport()?.0, entries, retired))
        })?;
        Ok(Version {
            session,
            transport,
            entries,
            cursor: format!("{:?}", self.store.last_cursor(reference)?),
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
        #[cfg(test)]
        {
            *IO_WAITS
                .lock()
                .unwrap()
                .entry(reference.to_owned())
                .or_default() += 1;
        }
        drop(guard.take());
        let value = work.await;
        *guard = Some(self.lock(reference).await);
        let after = self.io_version(reference)?;
        let changed = match scope {
            Scope::Window => after != before,
            Scope::Setup => after.session != before.session,
            Scope::Host => after.session != before.session,
        };
        if changed {
            // Info, not a warning: most of these come from the runner's own background
            // reads of the host (`observe_locked`), which drop their result and read
            // again on the next pass. The ones worth finding are where a caller's
            // request, such as a send, gets this as a `transient` refusal.
            tracing::info!(target: "runner", session = %reference,
                record = %(after.session != before.session),
                transport = %(after.transport != before.transport),
                entries = %(after.entries != before.entries),
                cursor = %(after.cursor != before.cursor),
                "the session changed while the runner waited on its host; this operation's answer is discarded");
            return Err(Box::new(Stale));
        }
        Ok(value)
    }
}
