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
//! So until a session's newest reply is known final, each pass first reads it back from
//! the server, and a reply stored before it was final that no longer matches its digest is
//! taken in again, with every message stored after it, in one history rewrite that raises
//! the session's history version ([`Runner::replace_after_prefix`]); the messages keep the
//! runs and deliveries they were stored with. A reply counts as stored before it was final
//! when the server still holds it unfinished, when this driver saw it stored or taken in
//! unfinished, or when it was created before the current server's launch and finished
//! after it, which only the new server's settling of an abandoned reply does. Any other
//! finished reply is final, and a change to it is refused by reads as before. The check
//! also runs once for each session after the driver starts, which repairs a reply that an
//! earlier build pinned to a body the server has since changed.
use super::*;

/// For tests: the sessions whose newest reply the driver never checks, as builds before
/// the check behaved, so a test can leave a reply pinned to its earlier body.
#[cfg(test)]
pub(crate) static UNCHECKED: std::sync::LazyLock<Mutex<std::collections::HashSet<String>>> =
    std::sync::LazyLock::new(Default::default);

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
    /// hand-outs of calls stood before the pass read the server, and `launched_at_ms` when
    /// the current server was launched, if its holder recorded it.
    pub(super) async fn check_newest_reply(
        &self,
        runner: &Arc<Runner>,
        client: &Client,
        native: &str,
        reference: &str,
        read_at: crate::runner::DispatchMark,
        launched_at_ms: Option<u64>,
    ) -> Result<bool, Failure> {
        #[cfg(test)]
        if UNCHECKED.lock().unwrap().contains(native) {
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
            || finished_by_this_server(&row, launched_at_ms);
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
        let finished_reply = finished.then(|| rows[0].clone());
        let messages = rows
            .into_iter()
            .map(message)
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
        runner
            .replace_after_prefix(reference, newest.kept, batch, Default::default(), read_at)
            .await
            .map_err(|error| handing_failure(error.to_string(), Some(newest.mid.clone())))?;
        tracing::warn!(target: "opencode2", session = %native, reference = %reference,
            message = %newest.mid, finished, after = newest.after.len(),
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

/// Whether `row`, a finished reply, was created before the current server's launch
/// (`launched_at_ms`) and finished after it: a reply a stopped server left unfinished,
/// which the current server finished when it settled it.
fn finished_by_this_server(row: &Value, launched_at_ms: Option<u64>) -> bool {
    let (Some(launched), Some(created), Some(completed)) = (
        launched_at_ms,
        row["time"]["created"].as_u64(),
        row["time"]["completed"].as_u64(),
    ) else {
        return false;
    };
    created < launched && completed >= launched
}
