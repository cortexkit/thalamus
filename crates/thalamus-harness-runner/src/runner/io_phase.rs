use super::{session_lock::SessionGuard, Runner};
use serde_json::{json, Value};

/// The members of a session record the check below compares. Selecting only these
/// avoids copying and scanning the large plan-change payload around every host call.
#[derive(Clone, serde::Deserialize, Default, Debug, PartialEq)]
#[serde(default)]
pub(super) struct IoMembers {
    lineage: Value,
    lineage_no: Value,
    host: Value,
    parked: Value,
    expired_at: Value,
    ended_reason: Value,
    render_tags: Value,
}

impl IoMembers {
    pub(super) const PATHS: &'static [&'static str] = &[
        "$.lineage",
        "$.lineage_no",
        "$.host",
        "$.parked",
        "$.expired_at",
        "$.ended_reason",
        "$.render_tags",
    ];
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runner::{stand_in, tests_sweep_cost};
    use serde_json::json;

    /// The guard a wrapper takes again after host work is recorded at the wrapper's
    /// caller, so a long hold after a host wait names the code that held it.
    #[tokio::test]
    async fn a_guard_taken_again_after_host_work_is_recorded_at_the_caller() {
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
        let (r, s) = (&rig.runner, reference.as_str());
        let mut g = Some(r.lock(s).await);
        let (done, line) = (r.session_io(s, &mut g, async {}).await, line!());
        done.unwrap();
        let at = g.as_ref().unwrap().held_at();
        assert_eq!((at.file(), at.line()), (file!(), line));
        let (done, line) = (r.session_io_identity(s, &mut g, async {}).await, line!());
        done.unwrap();
        let at = g.as_ref().unwrap().held_at();
        assert_eq!((at.file(), at.line()), (file!(), line));
        let (done, line) = (r.session_io_host(s, &mut g, async {}).await, line!());
        done.unwrap();
        let at = g.as_ref().unwrap().held_at();
        assert_eq!((at.file(), at.line()), (file!(), line));
    }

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
                    tx.session_projection::<IoMembers>(IoMembers::PATHS)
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

    #[tokio::test]
    async fn repeated_sweep_and_io_reads_reuse_projections_until_the_record_commits() {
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
        tests_sweep_cost::large_change(&mut session, 24);
        rig.runner
            .store
            .write(&reference, |tx| tx.put_session(&session, rig.runner.now()))
            .unwrap();

        let (_, hits) = tests_sweep_cost::cache_hits(|| {
            for _ in 0..3 {
                assert!(!rig
                    .runner
                    .sweep_session(&reference)
                    .unwrap()
                    .unwrap()
                    .parked());
                assert_eq!(
                    rig.runner.io_version(&reference).unwrap().session["parked"],
                    false
                );
            }
        });
        assert_eq!(
            hits, 4,
            "two cold reads should fill the typed projections; later reads should hit"
        );

        let rejected = rig.runner.store.write(&reference, |tx| {
            tx.set_parking_flags(true, false)?;
            Err::<(), _>(rusqlite::Error::InvalidQuery)
        });
        assert!(rejected.is_err());
        let (version, hits) =
            tests_sweep_cost::cache_hits(|| rig.runner.io_version(&reference).unwrap());
        assert_eq!(version.session["parked"], false);
        assert_eq!(
            hits, 1,
            "a rollback must leave the cached generation current"
        );

        rig.runner
            .store
            .write(&reference, |tx| tx.set_parking_flags(true, false))
            .unwrap();
        let (_, hits) = tests_sweep_cost::cache_hits(|| {
            assert!(rig
                .runner
                .sweep_session(&reference)
                .unwrap()
                .unwrap()
                .parked());
            assert_eq!(
                rig.runner.io_version(&reference).unwrap().session["parked"],
                true
            );
        });
        assert_eq!(hits, 0, "both projections must miss after a record change");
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

/// Turns a refusal met while the runner looks at a session on its host into that look's error.
/// When the refusal says that the session changed meanwhile, the error does too ([`stale`]), so
/// that the look is repeated.
pub(super) fn passed_on(refusal: super::Refusal) -> crate::Error {
    if stale_refusal(&refusal) {
        Box::new(Stale)
    } else {
        refusal.message.into()
    }
}

/// For tests: per session, how many times the runner released the session's lock to
/// wait on work outside it ([`Runner::session_io`] and its variants).
#[cfg(any(test, feature = "test-seams"))]
static IO_WAITS: std::sync::Mutex<std::collections::BTreeMap<String, u64>> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());

/// How many times the runner released `reference`'s lock to wait on outside work.
#[cfg(any(test, feature = "test-seams"))]
pub fn io_waits(reference: &str) -> u64 {
    IO_WAITS
        .lock()
        .unwrap()
        .get(reference)
        .copied()
        .unwrap_or(0)
}

/// For tests: how many of a runner's next looks at its hosts are thrown away, as if the session
/// had changed meanwhile, by the runner's address.
#[cfg(any(test, feature = "test-seams"))]
static THROWN_AWAY: std::sync::Mutex<std::collections::BTreeMap<usize, usize>> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());

#[cfg(any(test, feature = "test-seams"))]
impl Runner {
    /// Throw away the next `looks` looks, and answer how many of an earlier call are left.
    pub fn throw_away_looks(&self, looks: usize) -> usize {
        let key = std::ptr::from_ref(self) as usize;
        let left = THROWN_AWAY.lock().unwrap().insert(key, looks);
        left.unwrap_or(0)
    }

    fn throws_away(&self) -> bool {
        let key = std::ptr::from_ref(self) as usize;
        match THROWN_AWAY.lock().unwrap().get_mut(&key) {
            Some(left) if *left > 0 => {
                *left -= 1;
                true
            }
            _ => false,
        }
    }
}

impl Runner {
    fn io_version(&self, reference: &str) -> Result<Version, crate::Error> {
        let (session, transport, entries, _) = self.store.io_facts(reference, |tx, row| {
            let row = row.unwrap_or_default();
            let retired = !row.expired_at.is_null();
            // A retained tombstone names the erased lineage until fresh admission.
            // Its content catalog and compaction state no longer belong to a window.
            let entries = match row.lineage.as_str() {
                Some(lineage) if !retired => tx.entry_catalog(lineage)?.end,
                _ => 0,
            };
            let mut session = json!({"lineage":row.lineage,"lineage_no":row.lineage_no,
                "host":row.host,"parked":row.parked,"expired_at":row.expired_at,
                "ended_reason":row.ended_reason,
                "render_tags":row.render_tags});
            if self.follows_folder() {
                session["project_root"] = tx
                    .session_projection::<(Value, Value)>(&[
                        "$.project_root",
                        "$.launch.project_root",
                    ])?
                    .map_or(Value::Null, |(recorded, launch)| json!([recorded, launch]));
                session["replacing_workdir"] = json!(self.replacing_workdir(reference));
            }
            Ok((session, tx.transport_seq()?.unwrap_or(0), entries, retired))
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
    ///
    /// Not an `async fn`, so that `#[track_caller]` takes effect: the guard taken again
    /// after the work is recorded at this function's caller, and a long hold after a host
    /// wait is logged at the code that held it, not here.
    #[track_caller]
    pub(super) fn session_io<'a, T, W>(
        &'a self,
        reference: &'a str,
        guard: &'a mut Option<SessionGuard>,
        work: W,
    ) -> impl std::future::Future<Output = Result<T, crate::Error>> + 'a
    where
        T: 'a,
        W: std::future::Future<Output = T> + 'a,
    {
        let caller = std::panic::Location::caller();
        self.session_io_check(reference, guard, work, Scope::Window, caller)
    }

    #[track_caller]
    pub(super) fn session_io_identity<'a, T, W>(
        &'a self,
        reference: &'a str,
        guard: &'a mut Option<SessionGuard>,
        work: W,
    ) -> impl std::future::Future<Output = Result<T, crate::Error>> + 'a
    where
        T: 'a,
        W: std::future::Future<Output = T> + 'a,
    {
        let caller = std::panic::Location::caller();
        self.session_io_check(reference, guard, work, Scope::Setup, caller)
    }

    /// Host policy reads do not depend on a rendered view or its publication
    /// progress. Their target must still be the same live session when they finish.
    #[track_caller]
    pub(super) fn session_io_host<'a, T, W>(
        &'a self,
        reference: &'a str,
        guard: &'a mut Option<SessionGuard>,
        work: W,
    ) -> impl std::future::Future<Output = Result<T, crate::Error>> + 'a
    where
        T: 'a,
        W: std::future::Future<Output = T> + 'a,
    {
        let caller = std::panic::Location::caller();
        self.session_io_check(reference, guard, work, Scope::Host, caller)
    }

    /// Read the catalog outside the session lock. A plan or route change invalidates
    /// the decision that requested the fact, even if the host is still the same.
    pub(super) async fn floor_catalog_io<T>(
        &self,
        reference: &str,
        guard: &mut Option<SessionGuard>,
        before: &super::SessionRecord,
        work: impl std::future::Future<Output = T>,
    ) -> Result<Option<(super::SessionRecord, T)>, crate::Error> {
        let fact = match self.session_io_host(reference, guard, work).await {
            Ok(fact) => fact,
            Err(error) if stale(&error) => return Ok(None),
            Err(error) => return Err(error),
        };
        let latest = self.session(reference).map_err(|error| error.message)?;
        Ok(latest
            .filter(|latest| {
                latest.baseline.applied_generation == before.baseline.applied_generation
                    && latest.plan_identity == before.plan_identity
                    && latest.change == before.change
                    && latest.frozen == before.frozen
                    && latest.host_model == before.host_model
                    && latest.launch.model == before.launch.model
            })
            .map(|latest| (latest, fact)))
    }

    async fn session_io_check<T>(
        &self,
        reference: &str,
        guard: &mut Option<SessionGuard>,
        work: impl std::future::Future<Output = T>,
        scope: Scope,
        caller: &'static std::panic::Location<'static>,
    ) -> Result<T, crate::Error> {
        assert!(
            guard.is_some(),
            "session I/O must start from a guarded snapshot"
        );
        let before = self.io_version(reference)?;
        #[cfg(any(test, feature = "test-seams"))]
        {
            *IO_WAITS
                .lock()
                .unwrap()
                .entry(reference.to_owned())
                .or_default() += 1;
        }
        drop(guard.take());
        let value = work.await;
        *guard = Some(self.lock_at(reference, caller).await);
        let after = self.io_version(reference)?;
        let changed = match scope {
            Scope::Window => after != before,
            Scope::Setup => after.session != before.session,
            Scope::Host => after.session != before.session,
        };
        #[cfg(any(test, feature = "test-seams"))]
        let changed = changed || self.throws_away();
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
