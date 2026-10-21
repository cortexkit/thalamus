//! Shared permanent-deletion path for expiry and explicit deletion.
use super::*;

impl Runner {
    pub(super) fn cleanup_complete(&self, session_ref: &str, lineage: &str) -> Result<bool, Error> {
        self.store.read(session_ref, |tx| {
            Ok(tx.cleanup_pending(lineage)? == [false; 3])
        })
    }

    pub(super) async fn finish_cleanup(
        &self,
        session_ref: &str,
        session: &SessionRecord,
    ) -> Result<(), Error> {
        let pending = self
            .store
            .snapshot(session_ref, |tx| tx.cleanup_pending(&session.lineage))?;
        // Stop native writers before removing shared content. A failed stop leaves
        // all cleanup receipts pending; the watcher will try again.
        if pending[2] {
            if let Some(host) = &session.host {
                self.host.stop(&session.key, &host.id).await?;
            }
        }
        if pending[0] && self.erase_compaction(session_ref) {
            self.store.write(session_ref, |tx| {
                tx.cleanup_done(&session.lineage, "compaction")
            })?;
        }
        if pending[1] {
            let erased = self
                .store
                .erase_shim(session.host.as_ref().map(|host| host.native_id.0.as_str()));
            if erased.is_ok() {
                self.store
                    .write(session_ref, |tx| tx.cleanup_done(&session.lineage, "shim"))?;
            } else if let Err(error) = erased {
                tracing::warn!(target: "runner", %error, "shim journal erasure will retry");
            }
        }
        if pending[2] {
            let deleted = match &session.host {
                Some(host) => self.host.delete(&session.key, &host.id).await,
                None => true,
            };
            if deleted {
                self.store.write(session_ref, |tx| {
                    tx.tombstone_deleted(&session.lineage)?;
                    tx.cleanup_done(&session.lineage, "host")
                })?;
            }
        }
        Ok(())
    }
}
