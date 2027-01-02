//! Keeping a session's newest stored reply in step with the server when it was stored
//! before it was final ([`crate::runner::provisional_reply`]).
//!
//! A reply whose server stopped while it streamed is stored unfinished, as it then stood
//! ([`store_rows`]), and OpenCode can still change it. OpenCode 2.3.0 marks each tool call
//! such a reply left running as interrupted, either when the session's run is interrupted
//! on the new server or before the session's next model request, and it may mark the
//! reply finished a moment later. A pass that read the reply before such a change stored
//! the digest of the earlier body, and every read of the reply after it was refused, so
//! each of the session's turns failed.
//!
//! So until a session's newest reply is known final, each pass reads it back from the
//! server before storing new rows. A reply stored before it was final that no longer
//! matches its digest is taken in again with the messages after it, in one rewrite that raises
//! the session's history version ([`Runner::replace_after_prefix`]); the messages keep the
//! runs and deliveries they were stored with. A reply counts as stored before it was final
//! when the server still holds it unfinished, when this driver saw it stored or taken in
//! unfinished, or when the server holds it finished with neither the model's finish
//! reason nor an error. On the first check after startup, a finished reply with OpenCode's
//! aborted error shape can also have been stored before it was final. A reply already taken
//! in after a person's stop matches its digest and isn't rewritten. Other finished replies
//! remain final, and a change to them is refused by reads as before.
use super::*;

#[cfg(test)]
mod tests;

/// Let a test read after the replacement commits but before the pass goes on.
#[cfg(test)]
pub(super) struct RetakePause {
    pub(super) published: tokio::sync::oneshot::Sender<()>,
    pub(super) resume: tokio::sync::oneshot::Receiver<()>,
}

/// What the driver knows of a session's newest stored reply ([`Driver::newest_replies`]).
/// A session with no entry has a newest reply not checked since the driver started.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum NewestReply {
    /// The reply (`None`: no reply a check could take in again) is final.
    Final(Option<String>),
    /// The reply was stored, or taken in again, before it was final: OpenCode may still
    /// change it, finishing it included.
    Provisional(String),
}

impl Driver {
    /// Check `native`'s newest stored reply against the server unless it is known final,
    /// and take it in again when it changed since it was stored before it was final.
    /// Answers whether the session's history was rewritten. `read_at` is where the runner's
    /// hand-outs of calls stood before the pass read the server.
    pub(super) async fn check_newest_reply(
        &self,
        runner: &Arc<Runner>,
        client: &Client,
        native: &str,
        reference: &str,
        read_at: crate::runner::DispatchMark,
    ) -> Result<bool, Failure> {
        #[cfg(test)]
        if self
            .skip_reply_checks
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            return Ok(false);
        }
        let stored = |detail: String| Failure::Ingest { detail, at: None };
        let read =
            |error: thalamus_harness_opencode::http::ClientError| Failure::Read(error.to_string());
        let newest = runner
            .newest_reply(reference)
            .map_err(|error| stored(error.to_string()))?;
        let known = self.newest_replies.lock().unwrap().get(native).cloned();
        let mid = newest.as_ref().map(|reply| reply.mid.clone());
        if known == Some(NewestReply::Final(mid.clone())) {
            return Ok(false);
        }
        let Some(newest) = newest else {
            self.know_reply(native, NewestReply::Final(None));
            return Ok(false);
        };
        // A reply gone from the server is the undo check's, later in the pass.
        let Some(row) = client.message(native, &newest.mid).await.map_err(read)? else {
            return Ok(false);
        };
        let finished = row["time"]["completed"].is_number();
        let now = if finished {
            NewestReply::Final(Some(newest.mid.clone()))
        } else {
            NewestReply::Provisional(newest.mid.clone())
        };
        if runner
            .host_body_unchanged(reference, &row, &newest.digest)
            .map_err(|error| stored(error.to_string()))?
        {
            self.know_reply(native, now);
            return Ok(false);
        }
        let provisional = !finished
            || known == Some(NewestReply::Provisional(newest.mid.clone()))
            || settled_unanswered(&row)
            || (known.is_none() && settled_interrupted(&row));
        if !provisional {
            self.know_reply(native, now);
            return Ok(false);
        }
        let mut rows = vec![row];
        for mid in &newest.after {
            match client.message(native, mid).await.map_err(read)? {
                Some(row) => rows.push(row),
                // The undo check sees to a removed message first; a later pass comes back.
                None => return Ok(false),
            }
        }
        if self.host.retry_free_seals(client).await {
            for row in &mut rows {
                crate::runner::store::harness_content::omit_opencode2_retry(row);
            }
        }
        let finished_reply = finished.then(|| rows[0].clone());
        let messages = rows
            .into_iter()
            .map(|row| message(row).map(|(message, _)| message))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| stored(error.to_string()))?;
        let batch = Batch {
            historical: false,
            lineage: newest.lineage.clone(),
            base: None,
            messages,
            steps: Vec::new(),
            refusal: None,
        };
        // Drain reads of the old kept transcript before publishing the new digest.
        // Another pass for this session cannot feed its window until this pass ends;
        // reads that refill it in the meantime go back to the server.
        self.host.events_missed(native).await;
        runner
            .replace_after_prefix(reference, newest.kept, batch, Default::default(), read_at)
            .await
            .map_err(|error| handing_failure(error.to_string(), Some(newest.mid.clone())))?;
        // A retake publishes the new digest before the regular rewrite check can see
        // the change. Record the event here when OpenCode announced the rewrite.
        let announced = self
            .rewritten
            .lock()
            .unwrap()
            .get(native)
            .is_some_and(|mids| mids.contains(&newest.mid));
        if announced {
            runner
                .record_transcript_change(reference, newest.ordinal)
                .await;
        }
        #[cfg(test)]
        {
            let pause = self.retake_pause.lock().unwrap().take();
            if let Some(pause) = pause {
                pause.published.send(()).unwrap();
                pause.resume.await.unwrap();
            }
        }
        tracing::warn!(target: "opencode2", session = %native, reference = %reference,
            message_id = %newest.mid, finished, after = newest.after.len(),
            "a reply stored before it was final changed on the server; took it in again with the messages after it");
        self.know_reply(native, now);
        // A reply OpenCode has now finished is settled as any finished reply stored by a
        // pass is: its output references are resolved and its live text is dropped.
        if let Some(reply) = finished_reply {
            settle_replies(runner, reference, &[reply]).await;
        }
        after_intake(runner, reference, true).await;
        Ok(true)
    }

    pub(super) fn know_reply(&self, native: &str, reply: NewestReply) {
        self.newest_replies
            .lock()
            .unwrap()
            .insert(native.to_owned(), reply);
    }

    /// Note what an intake of `native`'s messages stored: a reply stored unfinished
    /// leaves the newest reply to the next pass's check; otherwise a finished reply stored
    /// now is the newest, and final.
    pub(super) fn note_stored_replies(&self, native: &str, stored: &Stored) {
        if !stored.abandoned.is_empty() {
            self.newest_replies.lock().unwrap().remove(native);
        } else if let Some(newest) = stored.replies.last().and_then(|row| row["id"].as_str()) {
            self.know_reply(native, NewestReply::Final(Some(newest.to_owned())));
        }
    }
}

/// Whether `row`, a finished reply, holds neither the model's finish reason nor an error:
/// OpenCode 2.3.0 finishes a reply that way only when it settles one a stopped server left
/// unfinished, marking its running calls interrupted.
fn settled_unanswered(row: &Value) -> bool {
    row["finish"].is_null() && row["error"].is_null()
}

/// OpenCode 2.4.5 also completes a step whose streaming server stopped with an aborted
/// error, as it does for a person's stop. The digest check above leaves a reply already
/// taken in after a stop alone.
fn settled_interrupted(row: &Value) -> bool {
    row["finish"] == "error" && row["error"]["type"] == "aborted"
}
