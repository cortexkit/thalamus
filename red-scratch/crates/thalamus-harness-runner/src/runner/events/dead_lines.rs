//! The background task that deletes a session's dead history lines once the sweep finds
//! that the session moved to another line. Kept apart from `events.rs`, whose job is
//! keeping runs in step with the host.
use super::*;

/// How long the dead-line task waits between two of its writes, so a session writing
/// meanwhile never waits behind more than one of them.
const DEAD_LINE_PAUSE: std::time::Duration = std::time::Duration::from_millis(20);

impl Runner {
    /// Start the task that deletes dead history lines ([`store::dead_lines`]) when a
    /// session moved to another line since the task last ran. With no session moved this
    /// checks one in-memory set and reads nothing from the store.
    pub(super) fn delete_changed_lines_later(&self) {
        if !self.store.lines_changed.any() {
            return;
        }
        let Some(runner) = self.self_ref.upgrade() else {
            return;
        };
        let _task = tokio::spawn(async move { runner.delete_changed_lines().await });
        #[cfg(test)]
        self.sweep_cleanups.lock().unwrap().push(_task);
    }

    /// Delete the dead lines of each session whose line changed, one session at a time.
    /// A session busy meanwhile is raised again, and a later sweep tries it again. Only
    /// one such task runs at a time; a call while one runs returns at once, and the
    /// running one or the next sweep takes the sessions raised meanwhile.
    pub(crate) async fn delete_changed_lines(&self) {
        let Some(_running) = self.store.lines_changed.start() else {
            return;
        };
        for session_ref in self.store.lines_changed.take() {
            if !self.delete_dead_lines(&session_ref).await {
                self.store.lines_changed.raise(&session_ref);
            }
        }
    }

    /// Delete every dead line of `session_ref`, one write at a time, with a yield and a
    /// short pause between writes. Each write takes the session's lock only if it is
    /// free, so the deletes never hold up a session's own work: answers `false` when the
    /// lock was busy and the session needs another pass.
    async fn delete_dead_lines(&self, session_ref: &str) -> bool {
        let lines = {
            let Some(_guard) = self.try_lock_quiet(session_ref) else {
                return false;
            };
            match self.store.dead_lines_of(session_ref) {
                Ok(lines) => lines,
                Err(error) => {
                    tracing::warn!(target: "runner", session = session_ref, %error,
                        "dead history lines were not listed; the next start tries again");
                    return true;
                }
            }
        };
        for lineage in lines {
            let mut delete = store::dead_lines::LineDelete::new(session_ref, &lineage);
            let started = std::time::Instant::now();
            loop {
                tokio::task::yield_now().await;
                let Some(guard) = self.try_lock_quiet(session_ref) else {
                    return false;
                };
                let store = self.store.clone();
                let stepped = tokio::task::spawn_blocking(move || {
                    let step = delete.step(&store, store::dead_lines::BATCH);
                    (delete, step)
                })
                .await;
                drop(guard);
                let (stepped, step) = match stepped {
                    Ok(stepped) => stepped,
                    Err(error) => {
                        tracing::warn!(target: "runner", session = session_ref, lineage = %lineage,
                            %error, "a dead history line was not deleted; the next start tries again");
                        return true;
                    }
                };
                delete = stepped;
                match step {
                    Ok(store::dead_lines::Step::More(_)) => {
                        tokio::time::sleep(DEAD_LINE_PAUSE).await;
                    }
                    Ok(store::dead_lines::Step::Done(rows)) => {
                        tracing::info!(target: "runner", session = session_ref, lineage = %lineage,
                            rows, writes = delete.writes,
                            took_ms = started.elapsed().as_millis() as u64,
                            longest_write_ms = delete.longest_write.as_millis() as u64,
                            "dead history line deleted");
                        break;
                    }
                    Ok(store::dead_lines::Step::Stopped) => break,
                    Err(error) => {
                        tracing::warn!(target: "runner", session = session_ref, lineage = %lineage,
                            %error, "a dead history line was not deleted; the next start tries again");
                        return true;
                    }
                }
            }
        }
        true
    }
}
