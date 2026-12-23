//! Host facts on reads: the parts of a user message that its host wrote, not the person
//! (llm-runner 0.8.33 `host_parts`, display `host`/`host_code`, `tag_read` `host`).
//!
//! The user and synthetic facts are gated by [`super::HOST_PARTS`]. The runner marks
//! only what a host's own records identify exactly:
//!
//! - Claude Code: its interrupt and retry notes and the image notes its reader keeps, found in the
//!   session file (`claude_code::journal::host_parts`), served as `host_parts` on an
//!   opted-in `session.read` entry and as `host` on that message's display row. Both come
//!   from [`Runner::host_parts_of`], so the two forms always mark the same parts with the
//!   same codes, as the contract's agreement rule requires.
//! - OpenCode 2: native `synthetic` text, except messages written by a runner send.
//!   The entry codec only gives codes to the three fixed continuation texts.
//!
//! The separate stored fallback declaration gates assistant host parts and `model_fallback`,
//! the requested and answering model IDs. Both facts come from the entry codec, and a
//! session serves them only once its record is marked to (display rule 7).
//!
//! Raw `session.history` entries carry no host facts: the contract has no such member on
//! them. Model requests never change: the facts sit beside the stored body.
use super::{store::entry_codec::ServerFallbackFacts, Refusal, Runner, SessionRecord};
use cortexkit_role_llm_runner::display::{DisplayPart, DisplayRow};
use cortexkit_role_llm_runner::read::HostPart;
use serde_json::Value;

impl Runner {
    /// The server fallback facts a read serves beside assistant entry `message` of
    /// `session`. Empty while the switch is off, for any other role, and for a session
    /// whose record isn't marked to serve them ([`SessionRecord::serves_server_fallback`]):
    /// such a session keeps the bytes readers already hold until its history version is
    /// raised. A reply there that carries facts notes the session, so its next sweep
    /// visit raises and marks it ([`Self::serve_found_server_fallback`]).
    pub(super) fn stored_server_fallback_facts(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        role: &str,
        message: &Value,
    ) -> Result<ServerFallbackFacts, Refusal> {
        if role != "assistant" || !self.server_fallback_display_on() {
            return Ok(Default::default());
        }
        let codec = super::store::entry_codec::for_session(session)
            .map_err(|_| Refusal::transient("the entry codec is unreadable"))?;
        let facts = codec.server_fallback_facts(message);
        if session.serves_server_fallback {
            return Ok(facts);
        }
        if !facts.is_empty() {
            self.server_fallback_found
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .insert(session_ref.to_owned());
        }
        Ok(Default::default())
    }

    /// If a read found a reply carrying server fallback facts in `session_ref` while its
    /// record wasn't marked to serve them, raise the session's history version and mark
    /// it in one write ([`super::store::Tx::serve_server_fallback`]): from that write on,
    /// reads serve the facts under the new version. A session no read found such a reply
    /// in is never written. The write reads nothing from the host, so the caller may hold
    /// the session's lock.
    pub(crate) fn serve_found_server_fallback(&self, session_ref: &str) {
        if !self
            .server_fallback_found
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(session_ref)
        {
            return;
        }
        let now = self.now();
        match self
            .store
            .write(session_ref, |tx| tx.serve_server_fallback(now))
        {
            Ok(true) => {
                tracing::info!(target: "runner", session = session_ref,
                    "server fallback labels are served from now on, under a raised history version");
            }
            Ok(false) => {}
            Err(error) => {
                tracing::warn!(target: "runner", session = session_ref, %error,
                    "raising the history version to serve server fallback labels failed; the next read of such a reply tries again");
            }
        }
    }

    /// The host-written parts of entry `mid` of `session`, whose role the index recorded
    /// as `role`, in their stored order. Empty while the switch is off or for any entry
    /// but a user message. Body facts come from the entry codec; journal-only facts come
    /// from the harness's reader.
    ///
    /// Each fact names its part by the key the llm-runner contract's projection gives that
    /// part, which is the key the part carries on a display row: a reader applies a read
    /// entry's fact to the projected part with the same key. That is the stored part key
    /// except where the host's codec says otherwise (`EntryCodec::display_part_key`):
    /// OpenCode 2 stores a native `synthetic` message's one text under `text`, and the
    /// projection keys it `0`. The compaction contract names the same part by its stored
    /// key and only marks the fixed continuations, not every synthetic text part.
    #[allow(clippy::too_many_arguments)]
    pub fn host_parts_of(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        mid: &str,
        role: &str,
        message: &Value,
        sent: bool,
    ) -> Result<Vec<HostPart>, Refusal> {
        if !self.host_parts_on() || role != "user" {
            return Ok(Vec::new());
        }
        let codec = super::store::entry_codec::for_session(session)
            .map_err(|_| Refusal::transient("the entry codec is unreadable"))?;
        let mut parts = match codec.read_host_parts(message) {
            Some(_) if sent => Vec::new(),
            Some(parts) => parts,
            None => self.store.snapshot(session_ref, |tx| {
                tx.content_reader()?
                    .host_parts(&[mid])
                    .map(|mut found| found.remove(mid).unwrap_or_default())
                    .map_err(rusqlite::Error::InvalidParameterName)
            })?,
        };
        for fact in &mut parts {
            fact.part = codec.display_part_key(message, &fact.part);
        }
        Ok(parts)
    }
}

/// Mark each part of a user or native synthetic row that `facts` names by its key:
/// `host: true`, with the fact's code when it has one.
pub(super) fn mark_row(row: &mut DisplayRow, facts: &[HostPart]) {
    if matches!(row.role.as_str(), "user" | "synthetic") {
        mark_parts(row, facts);
    }
}

pub(super) fn mark_fallback_row(row: &mut DisplayRow, facts: ServerFallbackFacts) {
    if row.role == "assistant" {
        mark_parts(row, &facts.host_parts);
        if let Some(fallback) = facts.model_fallback {
            row.model_fallback = Some(fallback);
        }
    }
}

pub(super) fn mark_parts(row: &mut DisplayRow, facts: &[HostPart]) {
    if facts.is_empty() {
        return;
    }
    for part in &mut row.parts {
        let Some(fact) = facts.iter().find(|fact| fact.part == part.part()) else {
            continue;
        };
        *part = match &fact.host_code {
            Some(code) => part.clone().with_host_code(code),
            None => DisplayPart::with_host(part.clone(), true),
        };
    }
}

/// Copy the projected part's read fact into a citation. A native synthetic row type
/// alone no longer suffices: the read fact already excludes runner sends.
pub(super) fn tag_read_host(entry: &Value, key: &str) -> Option<Option<String>> {
    entry["host_parts"]
        .as_array()
        .and_then(|parts| parts.iter().find(|fact| fact["part"] == key))
        .map(|fact| fact["host_code"].as_str().map(str::to_owned))
}

#[cfg(any(test, feature = "test-seams"))]
pub fn record_host_text_samples(host: &str, read: &Value, row: &Value, tag: &Value) {
    let Some(path) = std::env::var_os("THALAMUS_HOST_TEXT_SAMPLE_DIR") else {
        return;
    };
    let dir = std::path::PathBuf::from(path);
    std::fs::create_dir_all(&dir).unwrap();
    for (name, value) in [("read", read), ("display", row), ("tag-read", tag)] {
        let body = serde_json::to_string_pretty(value).unwrap();
        for sensitive in ["@", "/Users/", "/home/", "/tmp/", "/run/", "Bearer ", "sk-"] {
            assert!(!body.contains(sensitive), "{host}-{name}: {sensitive}");
        }
        std::fs::write(dir.join(format!("{host}-{name}.json")), body + "\n").unwrap();
    }
}

#[cfg(test)]
mod tests;
