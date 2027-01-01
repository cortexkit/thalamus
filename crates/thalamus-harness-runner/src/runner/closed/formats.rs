//! The formats that a chat's sealed messages need, said before the chat moves to another runner
//! (the runner contract's `sealed_history.formats`).
//!
//! A runner refuses a part in a format that it doesn't know, and a person must not wait for a move
//! that ends there. So `role.describe` names what this version reads, and `session.head` and the
//! freeze answer name what a chat needs.

use std::time::Duration;

use cortexkit_role_llm_runner::sealed::Formats;
use thalamus_harness_archive::{readable_formats, written_formats, HARNESSES};

use super::super::Runner;

/// How long an answer waits for the names. They can need a key from the vault, once for each start.
const WAIT: Duration = Duration::from_secs(2);

/// An import keeps a reply's text as the source served it, with the section signs that are the
/// text's own. A runner from before this takes them out.
const REPLY_SIGNS: &str = "reply-section-signs/v1";

/// What this version reads in the parts of `stores`, and `own_signs` whether it keeps the section
/// signs of an imported reply.
pub(in crate::runner) fn readable(stores: &[String], own_signs: bool) -> Formats {
    let mut names = readable_formats();
    names.extend(own_signs.then(|| REPLY_SIGNS.to_owned()));
    names.sort_unstable();
    let stores = stores.iter().map(|store| (store.clone(), names.clone()));
    stores.collect()
}

impl Runner {
    /// The format names, for each store, that a runner needs to go on with the chat if it moved
    /// now: those of its parts, and those that sealing the rest here can add. `None` for a chat
    /// that this runner can't seal, and while the names can't be read. The caller holds no lock of
    /// the session.
    pub(in crate::runner) async fn sealed_formats(&self, reference: &str) -> Option<Formats> {
        match tokio::time::timeout(WAIT, self.read_sealed_formats(reference)).await {
            Ok(Ok(formats)) => formats,
            Ok(Err(why)) => {
                tracing::debug!(target: "closed", session = %reference, %why,
                    "a chat's sealed messages don't say their formats now");
                None
            }
            Err(_) => None,
        }
    }

    async fn read_sealed_formats(&self, reference: &str) -> Result<Option<Formats>, String> {
        let Some(files) = self.closed_files() else {
            return Ok(None);
        };
        let read = self.store.read(reference, |tx| {
            Ok((tx.closed_session()?, tx.has_own_signs()?))
        });
        let (closed, own_signs) = read.map_err(|error| error.to_string())?;
        let mut parts = Vec::new();
        if let Some(closed) = closed {
            if closed.part.damaged.is_some() {
                return Ok(None);
            }
            parts = closed.earlier;
            parts.extend(closed.part.reference);
        }
        let mut needed = written_formats();
        needed.extend(own_signs.then(|| REPLY_SIGNS.to_owned()));
        needed.sort_unstable();
        let mut formats = Formats::from([(HARNESSES.to_owned(), needed)]);
        for part in &parts {
            let names = files.formats(part).await;
            let list = formats.entry(part.store.clone()).or_default();
            list.extend(names.map_err(|error| error.to_string())?.iter().cloned());
            list.sort_unstable();
            list.dedup();
        }
        Ok(Some(formats))
    }
}
