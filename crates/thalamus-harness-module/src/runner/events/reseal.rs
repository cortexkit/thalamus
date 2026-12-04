//! Two once-per-session repair passes the sweep runs one batch at a time: resealing
//! replies stored before replies were served cleaned of echoed tags, so their records
//! match the bytes served, and the OpenCode 2 media backfill, which adds the media
//! records of messages stored without them. Kept apart from `events.rs`, whose job is
//! keeping runs in step with the host.
use super::*;

impl Runner {
    /// When the reseal pass ([`Self::reseal_replies`]) of `session_ref` runs its next
    /// batch: on the next tick while it is under way, after a failed batch's wait, and
    /// never once it has finished.
    pub(super) fn reseal_next(&self, session_ref: &str, now: u64) -> Next {
        match self
            .resealing
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session_ref)
        {
            None => Next::At(None),
            Some(crate::runner::Reseal {
                retry_at: Some(at), ..
            }) => after_wait(*at, now),
            Some(_) => Next::Now,
        }
    }

    /// Once per session, for a session that serves its model replies cleaned of echoed
    /// tags: move every reply stored before replies were served cleaned to the digest
    /// and descriptor record of its cleaned form ([`store::Tx::reseal_replies`]). Reads
    /// already serve those replies cleaned; this keeps their descriptor records true to
    /// the bytes served. Each batch reads its replies back from the harness, so the pass
    /// moves one batch per sweep, resuming after the last batch that committed; a batch
    /// in which a row changed while the harness was read is run again from its own
    /// cursor at the next sweep, and a failed batch waits [`RESEAL_RETRY`] before the
    /// pass tries again.
    pub(crate) async fn reseal_replies<'a>(
        &self,
        session_ref: &str,
        session: impl Into<super::sweep::Maintenance<'a>>,
    ) {
        let session = session.into();
        if !session.has_content || !session.cleans_replies {
            return;
        }
        if self
            .store
            .snapshot(session_ref, |tx| tx.replies_resealed())
            .unwrap_or(true)
        {
            return;
        }
        let Ok(codec) = store::entry_codec::for_harness(session.harness) else {
            return;
        };
        let start = {
            let resealing = self.resealing.lock().unwrap_or_else(|p| p.into_inner());
            crate::runner::Reseal::start(resealing.get(session_ref), std::time::Instant::now())
        };
        let Some(after) = start else {
            return;
        };
        // One batch per sweep: each batch reads its replies back from the harness, so a
        // session with thousands of replies is moved a batch at a time, not in one burst.
        let batch = match self
            .store
            .reseal_replies_later(session_ref, codec, after.clone(), RESEAL_BATCH, self.now())
            .await
        {
            Ok(batch) => batch,
            Err(error) => {
                tracing::warn!(target: "runner", session = session_ref, %error, "moving replies to their cleaned digest will retry in a minute");
                self.resealing
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .insert(
                        session_ref.to_owned(),
                        crate::runner::Reseal {
                            after,
                            retry_at: Some(std::time::Instant::now() + RESEAL_RETRY),
                        },
                    );
                return;
            }
        };
        // The batch ran on a blocking thread; let tasks that queued meanwhile run before
        // this one goes on.
        tokio::task::yield_now().await;
        // A row changed under the batch: keep the cursor where it was, so the next sweep
        // runs the same batch again.
        if batch.changed {
            self.resealing
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .insert(
                    session_ref.to_owned(),
                    crate::runner::Reseal {
                        after,
                        retry_at: None,
                    },
                );
            return;
        }
        if batch.kept > 0 {
            tracing::info!(target: "runner", session = session_ref, kept = batch.kept, "replies the harness changed or no longer holds keep their digest");
        }
        if let Some(next) = batch.next {
            self.resealing
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .insert(
                    session_ref.to_owned(),
                    crate::runner::Reseal {
                        after: Some(next),
                        retry_at: None,
                    },
                );
            return;
        }
        self.resealing
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(session_ref);
        if let Err(error) = self
            .store
            .write(session_ref, |tx| tx.mark_replies_resealed())
        {
            tracing::warn!(target: "runner", session = session_ref, %error, "recording the cleaned replies will retry");
            return;
        }
        tracing::info!(target: "runner", session = session_ref, "every stored reply is on the digest of its cleaned form");
    }

    /// Move the replies reads found still served in their earlier text
    /// ([`store::harness_content::EarlierSeals`]) to the current form's digest, and raise
    /// the session's history version in the same write ([`store::Tx::reseal_replies`]):
    /// from that write on they are served in their new text, under the new version.
    ///
    /// A change to how replies are cleaned changes the text of the few stored replies
    /// the old and new rules clean differently. Which sessions hold one is known only by
    /// reading their replies back, so no pass looks for them: a read that serves one
    /// notes it, and this moves what was noted. A batch that fails, or in which a row
    /// changed while the harness was read, drops its notes; the next read of such a
    /// reply notes it again.
    pub(crate) async fn reseal_found<'a>(
        &self,
        session_ref: &str,
        session: impl Into<super::sweep::Maintenance<'a>>,
    ) {
        let session = session.into();
        if !self.store.content.earlier.any(session_ref) {
            return;
        }
        let mids = self.store.content.earlier.take(session_ref);
        if !session.cleans_replies {
            return;
        }
        let Ok(codec) = store::entry_codec::for_harness(session.harness) else {
            return;
        };
        let found = mids.len();
        match self
            .store
            .reseal_named_later(session_ref, codec, mids, self.now())
            .await
        {
            Ok(batch) => {
                tracing::info!(target: "runner", session = session_ref, found,
                    moved = batch.released, retexted = batch.retexted, kept = batch.kept,
                    "replies read on the digest of an earlier served form are moved to the form served now");
            }
            Err(error) => {
                tracing::warn!(target: "runner", session = session_ref, found, %error,
                    "moving replies to the digest of the form served now failed; the next read of each finds it again");
            }
        }
    }

    /// One step of the media backfill for an OpenCode 2 session that may hold tool-result
    /// images stored without media records, or messages whose records list fewer part
    /// digests than the message has parts ([`store::media_backfill`]): a page of the
    /// scan of OpenCode 2's own database, a batch of the messages it named read back from
    /// the server and described again, or, once none is left, the session's new records
    /// put in place with one history-version raise. One step per sweep, so a long
    /// session is checked a bounded step at a time. A step that can't read OpenCode 2
    /// waits [`MEDIA_BACKFILL_RETRY`] before the session's pass tries again.
    ///
    /// Answers when the session's pass takes its next step: on the next tick after a
    /// step ran or couldn't read its progress, after a failed step's wait, and never
    /// once it has none left.
    pub(crate) async fn backfill_media<'a>(
        &self,
        session_ref: &str,
        session: impl Into<super::sweep::Maintenance<'a>>,
    ) -> Next {
        let session = session.into();
        use std::sync::atomic::Ordering;
        use store::media_backfill::Step;
        if session.harness != crate::runner::host::OPENCODE2
            || self.media_backfill_done.load(Ordering::Relaxed)
        {
            return Next::At(None);
        }
        let now = std::time::Instant::now();
        if let Some(at) = self
            .media_backfill_retry
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session_ref)
            .filter(|at| **at > now)
        {
            return after_wait(*at, self.now());
        }
        let step = match self
            .store
            .snapshot(session_ref, |tx| tx.media_backfill_step())
        {
            Ok(Some(step)) => step,
            Ok(None) => return Next::At(None),
            Err(error) => {
                tracing::warn!(target: "runner", session = session_ref, %error, "the media backfill's progress is unreadable; it will retry");
                return Next::Now;
            }
        };
        let outcome = match step {
            Step::Scan { after } => self.scan_media_rows(session_ref, after).await,
            Step::Read => self.read_media_batch(session_ref, session.harness).await,
            Step::Finish => {
                let at = self.now();
                self.store
                    .write(session_ref, |tx| tx.finish_media_backfill(at))
                    .map(|fixed| {
                        if fixed.messages > 0 {
                            tracing::info!(target: "runner", session = session_ref, messages = fixed.messages,
                                media = fixed.media, raised = fixed.sessions > 0,
                                "messages described again: media records and part digests now match their bodies");
                        }
                    })
                    .map_err(|error| error.to_string())
            }
        };
        let mut retry = self
            .media_backfill_retry
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        match outcome {
            Ok(()) => {
                retry.remove(session_ref);
                Next::Now
            }
            Err(error) => {
                tracing::warn!(target: "runner", session = session_ref, %error, "the media backfill will retry in a minute");
                retry.insert(session_ref.to_owned(), now + MEDIA_BACKFILL_RETRY);
                after_wait(now + MEDIA_BACKFILL_RETRY, self.now())
            }
        }
    }

    /// One page of the media backfill's scan of `session_ref`'s rows in OpenCode 2's own
    /// database, after `seq` `after`. A session whose messages no OpenCode 2 database
    /// holds is checked from the bodies the runner itself holds alone.
    pub(super) async fn scan_media_rows(
        &self,
        session_ref: &str,
        after: Option<i64>,
    ) -> Result<(), String> {
        use crate::opencode2::stored_media;
        let locator = self
            .store
            .snapshot(session_ref, |tx| tx.content_locator())
            .map_err(|error| error.to_string())?;
        let page = match locator {
            Some(store::harness_content::ContentLocator::Opencode2 { session, server }) => {
                let database = stored_media::database(&server);
                tokio::task::spawn_blocking(move || {
                    stored_media::scan(&database, &session, after, stored_media::PAGE_ROWS)
                })
                .await
                .map_err(|error| error.to_string())?
                .map_err(|error| error.to_string())?
            }
            _ => stored_media::Page {
                done: true,
                ..Default::default()
            },
        };
        self.store
            .write(session_ref, |tx| {
                tx.media_backfill_scanned(&page.found, page.through, page.done)
            })
            .map_err(|error| error.to_string())
    }

    /// One batch of the media backfill: the next messages its scan named, read back from
    /// the OpenCode 2 server (a body the runner holds is used as held), described again and
    /// staged. Before the server runs, the batch waits for it.
    pub(super) async fn read_media_batch(
        &self,
        session_ref: &str,
        harness: &str,
    ) -> Result<(), String> {
        let codec = store::entry_codec::for_harness(harness).map_err(|error| error.to_string())?;
        let (batch, reader) = self
            .store
            .snapshot(session_ref, |tx| {
                let batch = tx.media_backfill_batch(MEDIA_BACKFILL_BATCH)?;
                let reader = if batch.entries.iter().any(|entry| entry.held.is_none()) {
                    if let Some(store::harness_content::ContentLocator::Opencode2 {
                        server, ..
                    }) = tx.content_locator()?
                    {
                        if crate::opencode2::server_endpoint(&server).is_none() {
                            return Ok((batch, None));
                        }
                    }
                    Some(tx.content_reader()?)
                } else {
                    None
                };
                Ok((batch, Some(reader)))
            })
            .map_err(|error| error.to_string())?;
        let bodies = match reader {
            // The server isn't running yet: the next sweep tries again.
            None => return Ok(()),
            Some(None) => std::collections::HashMap::new(),
            Some(Some(reader)) => {
                let mids: std::collections::BTreeSet<String> = batch
                    .entries
                    .iter()
                    .filter(|entry| entry.held.is_none())
                    .map(|entry| entry.mid.clone())
                    .collect();
                reader.messages_later(mids.into_iter().collect()).await?
            }
        };
        self.store
            .write(session_ref, |tx| {
                tx.stage_media_records(codec, &batch, &bodies)
            })
            .map(drop)
            .map_err(|error| error.to_string())
    }

    /// Once no live session is left on the media backfill's list, record the pass finished
    /// and report what it fixed, once.
    pub(super) fn settle_media_backfill(&self) {
        use std::sync::atomic::Ordering;
        if self.media_backfill_done.load(Ordering::Relaxed) {
            return;
        }
        match self.store.settle_media_backfill() {
            Ok(store::media_backfill::Settled::Pending) => {}
            Ok(store::media_backfill::Settled::Finished(fixed)) => {
                tracing::info!(target: "runner", sessions_raised = fixed.sessions, messages = fixed.messages,
                    media = fixed.media, unread = fixed.unread,
                    "media backfill finished: OpenCode 2 media records and part digests match their bodies");
                self.media_backfill_done.store(true, Ordering::Relaxed);
            }
            Ok(store::media_backfill::Settled::Done) => {
                self.media_backfill_done.store(true, Ordering::Relaxed);
            }
            Err(error) => {
                tracing::warn!(target: "runner", %error, "the media backfill's state is unreadable; it will retry");
            }
        }
    }
}
