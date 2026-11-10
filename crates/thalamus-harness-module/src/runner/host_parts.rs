//! Host facts on reads: the parts of a user message that its host wrote, not the person
//! (llm-runner 0.8.33 `host_parts`, display `host`/`host_code`, `tag_read` `host`).
//!
//! Every fact is gated by the runner's switch ([`super::HOST_PARTS`]); while it is off,
//! nothing here adds a byte to any reply. With it on, the runner marks only what a host's
//! own records identify exactly:
//!
//! - Claude Code: its interrupt markers and the image notes its reader keeps, found in the
//!   session file (`claude_code::journal::host_parts`), served as `host_parts` on an
//!   opted-in `session.read` entry and as `host` on that message's display row. Both come
//!   from [`Runner::host_parts_of`], so the two forms always mark the same parts with the
//!   same codes, as the contract's agreement rule requires.
//! - OpenCode 2: a native `synthetic` message is host text by its own role, which carries
//!   no part facts. A `tag_read` answer resolving into one says `host`, with no code
//!   ([`tag_read_host`]). OpenCode 2's user messages have no per-part flag to mark.
//! - Pi: nothing; Pi writes no text of its own into a user entry.
//!
//! Raw `session.history` entries carry no host facts: the contract has no such member on
//! them. Model requests never change: the facts sit beside the stored body.
use super::{Refusal, Runner, SessionRecord};
use cortexkit_role_llm_runner::display::{DisplayPart, DisplayRow};
use cortexkit_role_llm_runner::read::HostPart;
use serde_json::Value;

impl Runner {
    /// The host-written parts of entry `mid` of `session`, whose role the index recorded
    /// as `role`, keyed as its stored parts are and in their order. Empty while the switch
    /// is off, for any entry but a user message, and on every host but Claude Code.
    pub(super) fn host_parts_of(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        mid: &str,
        role: &str,
    ) -> Result<Vec<HostPart>, Refusal> {
        if !self.host_parts_on() || role != "user" || session.harness != crate::claude_code::HARNESS
        {
            return Ok(Vec::new());
        }
        self.store
            .snapshot(session_ref, |tx| {
                tx.content_reader()?
                    .host_parts(&[mid])
                    .map(|mut found| found.remove(mid).unwrap_or_default())
                    .map_err(rusqlite::Error::InvalidParameterName)
            })
            .map_err(Into::into)
    }
}

/// Mark each part of `row`, a user message's display row, that `facts` names by its key:
/// `host: true`, with the fact's code when it has one.
pub(super) fn mark_row(row: &mut DisplayRow, facts: &[HostPart]) {
    if row.role != "user" || facts.is_empty() {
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

/// The host fact of a `tag_read` answer whose part is stored under `key` in `entry`, an
/// opted-in read entry of a session on `harness` as the answer serves it: `Some` with the
/// part's code (or none) when the part is host-written, from the entry's own `host_parts`
/// or because the entry is OpenCode 2's native `synthetic` message; `None` when the part
/// is the sender's.
pub(super) fn tag_read_host(harness: &str, entry: &Value, key: &str) -> Option<Option<String>> {
    if harness == crate::opencode2::HARNESS && entry["message"]["type"] == "synthetic" {
        return Some(None);
    }
    entry["host_parts"]
        .as_array()?
        .iter()
        .find(|fact| fact["part"] == key)
        .map(|fact| fact["host_code"].as_str().map(str::to_owned))
}

#[cfg(test)]
mod tests;
