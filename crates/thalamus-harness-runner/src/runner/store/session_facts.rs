//! Read-only session facts shared by the sweep and the host I/O fence.
use super::{Store, Tx};
use crate::runner::{io_phase::IoMembers, sweep::SweepSession};
use crate::sqlite_integer::read_u64;
use rusqlite::OptionalExtension;
use serde::de::DeserializeOwned;
use std::collections::{BTreeSet, HashMap};
use std::sync::MutexGuard;

/// The most sessions whose facts are kept. The sweep visits every session that hasn't expired
/// once a minute. If there are more of them than this, most visits have to read the session's
/// record again. A computer that runs agents all day has thousands of them.
const MAX_SESSIONS: usize = 16_384;
pub(super) const MAX_PROJECTION_BYTES: usize = 4 * 1024;

#[derive(Default)]
pub(super) struct Cache {
    generation: u64,
    entries: HashMap<String, Entry>,
    held: BTreeSet<String>,
}

#[derive(Default)]
struct Entry {
    generation: u64,
    sweep: Option<SweepSession>,
    io: Option<IoMembers>,
}

impl Cache {
    fn entry(&mut self, reference: &str) -> &mut Entry {
        if !self.entries.contains_key(reference) {
            if self.entries.len() == MAX_SESSIONS {
                // Every second one, whichever it is: the sweep comes to the sessions in the
                // same order each time, so the longest unused is the next one it needs.
                let mut keep = false;
                self.entries.retain(|_, _| {
                    keep = !keep;
                    keep
                });
            }
            self.generation = self
                .generation
                .checked_add(1)
                .expect("session fact generations exhausted");
            self.entries.insert(
                reference.to_owned(),
                Entry {
                    generation: self.generation,
                    ..Entry::default()
                },
            );
        }
        self.entries.get_mut(reference).unwrap()
    }

    fn current(&mut self, reference: &str, generation: u64) -> Option<&mut Entry> {
        self.entries
            .get_mut(reference)
            .filter(|entry| entry.generation == generation)
    }
}

/// Held across commit, so a reader never pairs a new SQLite snapshot with facts
/// from before the commit. Dropping this on rollback leaves the cache unchanged.
pub(super) struct Commit<'a> {
    cache: MutexGuard<'a, Cache>,
    touched: Vec<(String, bool)>,
}

impl Commit<'_> {
    pub(super) fn publish(mut self) {
        for (reference, on) in self.touched {
            // Removing the entry also retires its generation; it cannot be reused
            // by an in-flight reader or another fill for the same reference.
            self.cache.entries.remove(&reference);
            if on {
                self.cache.held.insert(reference);
            } else {
                self.cache.held.remove(&reference);
            }
        }
    }
}

impl Store {
    fn session_facts(&self) -> MutexGuard<'_, Cache> {
        self.session_facts.lock().unwrap_or_else(|p| p.into_inner())
    }

    pub(super) fn session_record_commit(
        &self,
        tx: &rusqlite::Transaction<'_>,
        touched: BTreeSet<String>,
    ) -> rusqlite::Result<Option<Commit<'_>>> {
        if touched.is_empty() {
            return Ok(None);
        }
        let touched = touched
            .into_iter()
            .map(|reference| {
                let on = crate::runner::hold::in_store(&Tx::detached(tx, &reference))?;
                Ok((reference, on))
            })
            .collect::<rusqlite::Result<_>>()?;
        Ok(Some(Commit {
            cache: self.session_facts(),
            touched,
        }))
    }

    pub(in crate::runner) fn load_session_holds(&self) -> Result<(), crate::Error> {
        let holds = self.db.with_read(|conn| {
            let mut query = conn.prepare(
                "SELECT session_ref FROM harness_runner_session
                 WHERE CASE WHEN json_valid(record) THEN json_extract(record,'$.hold.on')=1 ELSE 0 END",
            )?;
            let rows = query.query_map([], |row| row.get(0))?;
            rows.collect::<rusqlite::Result<_>>()
        })?;
        self.session_facts().held = holds;
        Ok(())
    }

    pub(in crate::runner) fn session_held(&self, reference: &str) -> bool {
        self.session_facts().held.contains(reference)
    }

    pub(super) fn forget_session_facts(&self, reference: &str) {
        self.session_facts().entries.remove(reference);
    }

    pub(in crate::runner) fn remember_session_hold(&self, reference: &str, on: bool) {
        let mut facts = self.session_facts();
        if on {
            facts.held.insert(reference.to_owned());
        } else {
            facts.held.remove(reference);
        }
    }

    #[cfg_attr(any(test, feature = "test-seams"), track_caller)]
    pub(in crate::runner) fn sweep_facts<R>(
        &self,
        reference: &str,
        finish: impl FnOnce(&Tx<'_>, Option<SweepSession>) -> rusqlite::Result<R>,
    ) -> Result<R, crate::Error> {
        self.projected_snapshot(
            reference,
            SweepSession::PATHS,
            |entry| &mut entry.sweep,
            finish,
        )
    }

    #[cfg_attr(any(test, feature = "test-seams"), track_caller)]
    pub(in crate::runner) fn io_facts<R>(
        &self,
        reference: &str,
        finish: impl FnOnce(&Tx<'_>, Option<IoMembers>) -> rusqlite::Result<R>,
    ) -> Result<R, crate::Error> {
        self.projected_snapshot(reference, IoMembers::PATHS, |entry| &mut entry.io, finish)
    }

    #[cfg_attr(any(test, feature = "test-seams"), track_caller)]
    fn projected_snapshot<T: Clone + PartialEq + DeserializeOwned, R>(
        &self,
        reference: &str,
        paths: &[&str],
        get: fn(&mut Entry) -> &mut Option<T>,
        finish: impl FnOnce(&Tx<'_>, Option<T>) -> rusqlite::Result<R>,
    ) -> Result<R, crate::Error> {
        self.snapshot(reference, |tx| {
            let (generation, cached) = {
                let mut cache = self.session_facts();
                let entry = cache.entry(reference);
                (entry.generation, get(entry).clone())
            };
            // Pin the SQLite snapshot between the two generation reads. In case a
            // newer process took the writer lease, or the fence cannot be read, use
            // SQLite for the projection too: our generations track only our writes.
            let owned = tx
                .tx
                .prepare_cached("SELECT epoch FROM cortexkit_fence WHERE id=0")
                .and_then(|mut query| query.query_row([], |row| read_u64(row, 0)).optional())
                .is_ok_and(|epoch| epoch == Some(self.db.epoch()));
            if let Some(cached) = cached.filter(|_| {
                owned
                    && self
                        .session_facts()
                        .current(reference, generation)
                        .is_some()
            }) {
                #[cfg(any(test, feature = "test-seams"))]
                crate::runner::tests_sweep_cost::count("session projection cache hit", 1);
                #[cfg(any(test, feature = "test-support", feature = "test-seams"))]
                if shadow_enabled() {
                    let fresh = tx.session_projection::<T>(paths).unwrap_or_else(|error| {
                        panic!("cached session facts for {reference} cannot be read from SQLite: {error}")
                    });
                    assert!(
                        fresh.as_ref() == Some(&cached),
                        "cached session facts differ from SQLite for {reference} ({})",
                        std::any::type_name::<T>()
                    );
                }
                return finish(tx, Some(cached));
            }

            let (row, small) = tx.session_projection_size::<T>(paths)?;
            if owned && small {
                if let Some(entry) = self.session_facts().current(reference, generation) {
                    *get(entry) = row.clone();
                }
            }
            finish(tx, row)
        })
    }
}

#[cfg(any(test, feature = "test-seams"))]
thread_local! {
    static MEASURING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(any(test, feature = "test-seams"))]
pub fn without_shadow() -> impl Drop {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            MEASURING.set(false);
        }
    }
    assert!(!MEASURING.replace(true));
    Reset
}

#[cfg(any(test, feature = "test-support", feature = "test-seams"))]
pub(in crate::runner) fn shadow_enabled() -> bool {
    // A test-seams build without test-support (the harness module's default-feature tests
    // and the binary they launch) checks only once a test calls `test_seams::switch_on`.
    #[cfg(all(not(test), not(feature = "test-support"), feature = "test-seams"))]
    if !crate::test_seams::on() {
        return false;
    }
    #[cfg(any(test, feature = "test-seams"))]
    return !MEASURING.get();
    #[cfg(not(any(test, feature = "test-seams")))]
    true
}

#[cfg(test)]
mod tests {
    use crate::runner::{stand_in, tests_sweep_cost};

    #[test]
    fn more_sessions_than_are_kept_still_find_facts_from_the_pass_before() {
        let mut cache = super::Cache::default();
        let sessions = super::MAX_SESSIONS + super::MAX_SESSIONS / 8;
        let mut kept = 0;
        for pass in 0..4 {
            for session in 0..sessions {
                let reference = session.to_string();
                kept += usize::from(pass > 0 && cache.entries.contains_key(&reference));
                cache.entry(&reference);
                assert!(cache.entries.len() <= super::MAX_SESSIONS);
            }
        }
        assert!(kept > sessions, "{kept} of {} visits", 3 * sessions);
    }

    #[tokio::test]
    async fn a_cross_session_commit_and_a_new_writer_fence_both_retire_cached_facts() {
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
        let sweep = || rig.runner.sweep_session(&reference).unwrap().unwrap();
        assert!(!sweep().parked());
        assert_eq!(tests_sweep_cost::cache_hits(sweep).1, 1);

        const PARK: &str = "UPDATE harness_runner_session SET record=json_set(record,'$.parked',json(?2)) WHERE session_ref=?1";
        rig.runner
            .store
            .write("another-session", |tx| {
                tx.change_session_record(&reference, PARK, &[&"true"])
            })
            .unwrap();
        let (facts, hits) = tests_sweep_cost::cache_hits(sweep);
        assert!(facts.parked());
        assert_eq!(hits, 0);
        assert_eq!(tests_sweep_cost::cache_hits(sweep).1, 1);

        // An older Store instance cannot observe a newer writer through its local
        // generation map. The fence is read in the same snapshot as the fallback.
        rig.store
            .with_conn_fenced(|tx| {
                tx.execute("UPDATE cortexkit_fence SET epoch=epoch+1 WHERE id=0", [])?;
                tx.execute(PARK, [&reference, "false"])?;
                Ok(())
            })
            .unwrap();
        let (facts, hits) = tests_sweep_cost::cache_hits(sweep);
        assert!(!facts.parked());
        assert_eq!(hits, 0);
    }
}
