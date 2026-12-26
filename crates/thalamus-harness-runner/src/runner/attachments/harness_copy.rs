//! Uploads whose bytes only the harness keeps.
//!
//! The harness stores a sent picture or file with its message. Once it did, and its copy is
//! byte for byte the upload, the runner's own copy is dropped and reads take the harness's.
//! The upload's row stays, with its type, size and SHA-256. A harness can store other bytes
//! than it was sent (Pi and Claude Code make a large picture smaller): the runner's copy is
//! then the only one of the original, and stays.
//!
//! Antigravity keeps a person's picture as a loose file that no message holds. The runner's
//! copy is what reads fall back on when that file is gone, so it stays too.
use super::super::store::uploads::{Place, StoredCopy};
use super::*;
use std::collections::BTreeSet;

/// How many uploads one visit of a session compares with the harness's copies.
const BATCH: usize = 16;
/// How long a session waits after a copy that couldn't be read or wasn't the upload.
const RETRY_MS: u64 = 60 * 60 * 1000;
/// How long a session waits after a look that found none. A busy session is visited every
/// second, and an old one has hundreds of uploads to compare.
const LOOK_MS: u64 = 60 * 1000;

/// What the watcher knows of the sessions' uploads that the harness may keep alone.
#[derive(Default)]
pub(crate) struct Copies {
    /// Sessions with a message that names the bytes of an upload the runner still holds.
    found: BTreeSet<String>,
    retry_at: BTreeMap<String, u64>,
}

enum Copy {
    Same(Vec<u8>),
    /// The runner still holds the message itself: the harness may not have it yet.
    Awaited,
    Unusable,
}

fn no_longer_kept() -> Refusal {
    let mut error = refused(errors::UPLOAD_GONE);
    error.message =
        "The chat's harness no longer has this file as it was sent. Upload it again.".into();
    error
}

impl Runner {
    fn upload_copies(&self) -> std::sync::MutexGuard<'_, Copies> {
        self.upload_copies.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Whether a visit looks for uploads that the harness may keep alone. The next look comes
    /// after [`LOOK_MS`], or at once when this one finds any.
    pub(in crate::runner) fn looks_for_upload_copies(
        &self,
        session_ref: &str,
        harness: &str,
    ) -> bool {
        if harness == crate::runner::host::ANTIGRAVITY {
            return false;
        }
        let now = self.now();
        let mut copies = self.upload_copies();
        if copies.retry_at.get(session_ref).is_some_and(|at| *at > now) {
            return false;
        }
        copies
            .retry_at
            .insert(session_ref.to_owned(), now.saturating_add(LOOK_MS));
        true
    }

    pub(in crate::runner) fn found_upload_copies(&self, session_ref: &str) {
        let mut copies = self.upload_copies();
        copies.found.insert(session_ref.to_owned());
        copies.retry_at.remove(session_ref);
    }

    pub(in crate::runner) fn forget_upload_copies(&self, known: &BTreeSet<&String>) {
        let mut copies = self.upload_copies();
        copies.found.retain(|session| known.contains(session));
        copies.retry_at.retain(|session, _| known.contains(session));
    }

    /// Drop the runner's bytes of the session's uploads that the harness stored unchanged.
    /// Called without the session's lock: the harness is read first, and the lock is taken
    /// for each drop.
    pub(in crate::runner) async fn leave_uploads_to_harness(&self, session_ref: &str) {
        if !self.upload_copies().found.remove(session_ref) {
            return;
        }
        if let Err(error) = self.leave_found_uploads(session_ref).await {
            tracing::warn!(target: "runner", session = session_ref, %error,
                "comparing uploads with the harness's copies will retry");
            self.retry_copies_later(session_ref);
        }
    }

    fn retry_copies_later(&self, session_ref: &str) {
        let at = self.now().saturating_add(RETRY_MS);
        self.upload_copies()
            .retry_at
            .insert(session_ref.to_owned(), at);
    }

    async fn leave_found_uploads(&self, session_ref: &str) -> Result<(), crate::Error> {
        let Some(session) = self.session(session_ref).map_err(|error| error.message)? else {
            return Ok(());
        };
        let copies = self.store.snapshot(session_ref, |tx| {
            tx.uploads_the_harness_has(&session.lineage, BATCH)
        })?;
        for copy in copies {
            match self
                .harness_copy(session_ref, &session.lineage, &copy)
                .await?
            {
                Copy::Same(_) => {}
                Copy::Awaited => continue,
                Copy::Unusable => {
                    tracing::warn!(target: "runner", session = session_ref, mid = copy.mid,
                        "the harness's copy of an upload isn't readable, so the runner keeps its own");
                    self.retry_copies_later(session_ref);
                    continue;
                }
            }
            // A send that names the upload holds this gate until the send is stored.
            let Ok(_send) = self.send_mutex(session_ref).try_lock_owned() else {
                return Ok(());
            };
            let _guard = self.lock(session_ref).await;
            // A session that is being moved can't be written; a later visit goes on.
            if self.store.cuts.gate.check(session_ref).is_err() {
                return Ok(());
            }
            let now = self.session(session_ref).map_err(|error| error.message)?;
            if now.is_none_or(|now| now.lineage != session.lineage) {
                return Ok(());
            }
            self.store.write(session_ref, |tx| {
                tx.leave_upload_to_harness(&session.lineage, &copy)
            })?;
        }
        Ok(())
    }

    /// The upload's bytes as the harness stored them with message `copy.mid`.
    async fn harness_copy(
        &self,
        key: &str,
        lineage: &str,
        copy: &StoredCopy,
    ) -> Result<Copy, crate::Error> {
        let held = self.store.snapshot(key, |tx| {
            tx.held_entry_value(lineage, &copy.mid, &copy.path)
        })?;
        if held.is_some() {
            return Ok(Copy::Awaited);
        }
        let entry = self
            .store
            .entry_later(key, false, |tx| tx.entry_index_by_mid(lineage, &copy.mid))
            .await?;
        let Some(entry) = entry else {
            return Ok(Copy::Unusable);
        };
        let stored = self
            .store
            .snapshot(key, |tx| tx.json_value(&entry.raw, &copy.path))?;
        let bytes = stored.and_then(|stored| data_url_range(&stored, 0, copy.size));
        Ok(match bytes {
            Some(bytes)
                if bytes.len() as u64 == copy.size
                    && cortexkit_role_llm_runner::content_digest::sha256_hex(&bytes)
                        == copy.sha256 =>
            {
                Copy::Same(bytes)
            }
            _ => Copy::Unusable,
        })
    }

    /// Of `ids`, the uploads whose bytes only the harness has.
    pub(in crate::runner) fn uploads_left_to_harness(
        &self,
        key: &str,
        ids: &[String],
    ) -> Result<Vec<String>, crate::Error> {
        self.store.snapshot(key, |tx| {
            let mut left = Vec::new();
            for id in ids {
                let place = tx.upload(id)?.map(|upload| upload.place);
                if place == Some(Place::Harness) && !left.contains(id) {
                    left.push(id.clone());
                }
            }
            Ok(left)
        })
    }

    /// Read uploads `ids` back from the harness, because a new send names them. The caller
    /// holds the session's send gate, so they aren't dropped again before the send is stored.
    pub(in crate::runner) async fn take_uploads_back(
        &self,
        key: &str,
        lineage: &str,
        ids: &[String],
    ) -> Result<(), Refusal> {
        for id in ids {
            let copies = self
                .store
                .snapshot(key, |tx| tx.harness_copies(lineage, id))?;
            let mut found = None;
            for copy in copies {
                match self.harness_copy(key, lineage, &copy).await {
                    Ok(Copy::Same(bytes)) => {
                        found = Some(bytes);
                        break;
                    }
                    Ok(_) => {}
                    Err(error) => {
                        tracing::warn!(target: "runner", session = key, %error,
                            "a file sent before can't be read back from the harness");
                    }
                }
            }
            let bytes = found.ok_or_else(no_longer_kept)?;
            self.store
                .write(key, |tx| tx.take_upload_back(id, &bytes))?;
        }
        Ok(())
    }

    /// Sweep until every upload that `session_ref` sent is left to its harness.
    #[cfg(any(test, feature = "test-seams"))]
    pub async fn uploads_left_for_test(&self, session_ref: &str) {
        for _ in 0..600 {
            let held: i64 = self
                .store
                .snapshot(session_ref, |tx| {
                    tx.tx.query_row(
                        "SELECT count(*) FROM harness_runner_upload_chunk WHERE session_ref=?1",
                        [session_ref],
                        |row| row.get(0),
                    )
                })
                .unwrap();
            if held == 0 {
                return;
            }
            self.sweep_sets
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .active
                .insert(session_ref.to_owned());
            {
                // A visit during the turn found nothing, and the next look isn't due yet.
                let due = self.now().saturating_add(LOOK_MS);
                let mut copies = self.upload_copies();
                if copies
                    .retry_at
                    .get(session_ref)
                    .is_some_and(|at| *at <= due)
                {
                    copies.retry_at.remove(session_ref);
                }
            }
            Box::pin(self.sweep()).await;
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        panic!("the runner still holds an upload of {session_ref}");
    }
}
