//! What the OpenCode 2 driver needs to keep a reply stored before it was final in step
//! with the host.
//!
//! When OpenCode 2's server stops while a reply streams, the reply stays unfinished in
//! OpenCode's store, and the driver takes it in as it then stood so the session's later
//! messages aren't held behind it forever. OpenCode can still change such a reply after
//! that: before the session's next model request, OpenCode 2.3.0 marks each tool the reply
//! left running as interrupted, which rewrites the reply's row. A read checks every body
//! against the digest taken at intake, so the changed reply would be refused on every
//! read from then on. The driver therefore checks the session's newest reply against the
//! host, and takes a changed one in again with everything stored after it, as a history
//! rewrite ([`Runner::replace_after_prefix`]).
use super::*;

/// A session's newest model reply on its current history line, as the runner indexed it,
/// with what a rewrite from it needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewestReply {
    /// The history line the reply is on.
    pub lineage: String,
    pub mid: String,
    /// The digest every read of the reply's body is checked against.
    pub digest: String,
    pub ordinal: u64,
    /// How many of the line's entries come before the reply: the prefix a rewrite keeps.
    pub kept: usize,
    /// The messages stored after the reply, oldest first.
    pub after: Vec<String>,
}

impl Runner {
    /// `session_ref`'s newest model reply ([`NewestReply`]). `None` when the line holds no
    /// reply, when its newest one isn't the host's message or isn't read back from the
    /// host, or when an entry stored after it is one the runner wrote itself: a rewrite
    /// takes the messages again from the host, which holds only its own.
    pub fn newest_reply(&self, session_ref: &str) -> Result<Option<NewestReply>, Error> {
        let Some(session) = self
            .session(session_ref)
            .map_err(|refusal| refusal.message)?
        else {
            return Ok(None);
        };
        let lineage = session.lineage;
        self.store.snapshot(session_ref, |tx| {
            let catalog = tx.entry_catalog(&lineage)?;
            let Some(ordinal) = catalog
                .last_assistant_ordinal
                .filter(|ordinal| *ordinal >= catalog.first_ordinal)
            else {
                return Ok(None);
            };
            let Some(mid) = tx.entry_mid(&lineage, ordinal)? else {
                return Ok(None);
            };
            let Some(entry) = tx.entry_index_by_mid(&lineage, &mid)? else {
                return Ok(None);
            };
            // A body the runner holds is served as held, so nothing the host changes
            // reaches a read of it.
            if entry.origin != "host" || entry.ordinal != ordinal || !entry.raw.is_empty() {
                return Ok(None);
            }
            let after = tx.line_entries_from(&lineage, ordinal + 1)?;
            if after.iter().any(|entry| !entry.host) {
                return Ok(None);
            }
            Ok(Some(NewestReply {
                lineage: lineage.clone(),
                mid,
                digest: entry.entry_digest,
                ordinal,
                kept: (ordinal - catalog.first_ordinal) as usize,
                after: after.into_iter().map(|entry| entry.mid).collect(),
            }))
        })
    }

    /// Whether `row`, a message as the host serves it now, is still the message a read
    /// checks against `digest`: the check every read of its body makes.
    pub fn host_body_unchanged(
        &self,
        session_ref: &str,
        row: &Value,
        digest: &str,
    ) -> Result<bool, Error> {
        let Some(session) = self
            .session(session_ref)
            .map_err(|refusal| refusal.message)?
        else {
            return Ok(false);
        };
        let codec = store::entry_codec::for_session(&session)?;
        let replies = self.store.snapshot(session_ref, |tx| tx.replies())?;
        Ok(store::harness_content::served_with_seal(
            codec.profile(),
            replies.newest(),
            row,
            digest,
        )?
        .is_some())
    }
}
