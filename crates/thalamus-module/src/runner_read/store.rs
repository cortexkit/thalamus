//! Bounded reads of the gateway's admitted-source index, never its live request.

use super::*;
use rusqlite::{params, Connection, OptionalExtension};
use thalamus_core::{
    conversation_key::conversation_key,
    mid::cc_step_state::{Head, Scope},
};

/// Room a descriptors page keeps for its own members (`lineage_id`,
/// `next_from_ordinal`) beside its messages.
const PAGE_ENVELOPE_ROOM: usize = 64 * 1024;

pub(super) struct Snapshot {
    pub(super) lineage: String,
    pub(super) last: Option<u64>,
    history_version: u64,
    updated_at_ms: Option<u64>,
}

impl Snapshot {
    pub(super) fn lineage(&self) -> &str {
        &self.lineage
    }
}

pub(super) struct Source {
    pub ordinal: u64,
    pub mid: String,
    pub provenance: Vec<u8>,
    pub admitted_at_ms: Option<u64>,
}

#[derive(Serialize)]
struct Page {
    messages: Vec<codec::Message>,
    #[serde(skip_serializing_if = "Option::is_none")]
    lineage_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_from_ordinal: Option<u64>,
}

fn snapshot(conn: &Connection, binding: &Binding) -> rusqlite::Result<Option<Snapshot>> {
    let (root, session, agent) = binding
        .coordinates()
        .map_err(|_| rusqlite::Error::InvalidQuery)?;
    let epoch = conn
        .query_row(
            "SELECT current_epoch FROM lineage_epoch WHERE session_id = ?1",
            [session],
            |row| row.get::<_, u64>(0),
        )
        .optional()?
        .unwrap_or(0);
    let key = conversation_key(session, agent, epoch);
    let encoded: Option<String> = conn
        .query_row(
            "SELECT state_json FROM cc_step_head WHERE conversation_key = ?1",
            [&key],
            |row| row.get(0),
        )
        .optional()?;
    let Some(encoded) = encoded else {
        return Ok(None);
    };
    let head: Head = serde_json::from_str(&encoded).map_err(|_| rusqlite::Error::InvalidQuery)?;
    if head.project != root {
        return Ok(None);
    }
    let lineage = Scope {
        project: head.project,
        conversation_key: key,
        epoch: head.fork,
    }
    .lineage_id();
    let last = conn.query_row("SELECT ordinal FROM cc_step_source WHERE lineage_id = ?1 ORDER BY ordinal DESC LIMIT 1", [&lineage], |row| row.get(0)).optional()?;
    let updated_at_ms = conn
        .query_row(
            "SELECT updated_at_ms FROM cc_step_lineage WHERE lineage_id = ?1",
            [&lineage],
            |row| row.get::<_, Option<u64>>(0),
        )
        .optional()?
        .flatten();
    Ok(Some(Snapshot {
        lineage,
        last,
        // The head stores the fork generation; an external high-water floor makes
        // recovery advance beyond generations already allocated. Today a gateway
        // lineage changes only when visible history is rewritten, not at a cut.
        history_version: head.fork,
        updated_at_ms,
    }))
}

impl RunnerRead {
    pub(super) fn snapshot(&self, binding: &Binding) -> Result<Option<Snapshot>, Refusal> {
        binding.coordinates()?;
        self.store
            .with_read(|conn| snapshot(conn, binding))
            .map_err(Refusal::unavailable)
    }

    pub(super) fn head(&self, binding: &Binding) -> Result<read::HeadMeta, Refusal> {
        let Some(snapshot) = self.snapshot(binding)? else {
            return Ok(read::HeadMeta::no_lineage());
        };
        if snapshot.last.is_none() {
            return Ok(read::HeadMeta::no_lineage());
        }
        // A populated legacy lineage may predate timestamp recording. HeadMeta
        // cannot express an unknown update time, so refuse until a new admission
        // records it rather than inventing a plausible Unix-epoch timestamp.
        let updated_at = snapshot
            .updated_at_ms
            .ok_or_else(|| Refusal::new(errors::TRANSIENT))?;
        let mut head = read::HeadMeta::new(snapshot.lineage, 0, updated_at)
            .with_history_version(snapshot.history_version);
        head.last_ordinal = snapshot.last;
        Ok(head)
    }

    /// The admission record frozen for `mid` in `lineage`: the bytes and numbers the
    /// model was shown for that message in that lineage.
    pub(super) fn admission_record(
        &self,
        lineage: &str,
        mid: &str,
    ) -> Result<Option<thalamus_core::mid::cc_step_state::StepRecord>, Refusal> {
        let encoded: Option<String> = self
            .store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT record_json FROM cc_step_record WHERE lineage_id = ?1 AND source_mid = ?2",
                    params![lineage, mid],
                    |row| row.get(0),
                )
                .optional()
            })
            .map_err(Refusal::unavailable)?;
        encoded
            .map(|encoded| serde_json::from_str(&encoded).map_err(Refusal::unavailable))
            .transpose()
    }

    /// Every admitted source of the binding's current lineage, in ordinal order, with
    /// that lineage's id; `None` before anything was admitted.
    pub(super) fn lineage_sources(
        &self,
        binding: &Binding,
    ) -> Result<
        Option<(
            String,
            Vec<thalamus_core::mid::cc_step_state::SourceMessage>,
        )>,
        Refusal,
    > {
        self.store
            .with_read(|conn| {
                let Some(snapshot) = snapshot(conn, binding)? else {
                    return Ok(None);
                };
                let mut statement = conn.prepare(
                    "SELECT ordinal, mid, ingest, provenance FROM cc_step_source \
                     WHERE lineage_id = ?1 ORDER BY ordinal",
                )?;
                let sources = statement
                    .query_map([&snapshot.lineage], |row| {
                        Ok(thalamus_core::mid::cc_step_state::SourceMessage {
                            ordinal: row.get(0)?,
                            mid: row.get(1)?,
                            ingest: row.get(2)?,
                            provenance: row.get(3)?,
                        })
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(Some((snapshot.lineage, sources)))
            })
            .map_err(Refusal::unavailable)
    }

    pub(super) fn read(
        &self,
        binding: &Binding,
        request: &read::ReadRequest,
    ) -> Result<Vec<u8>, Refusal> {
        // Refuses `view: "model"` with descriptors by naming `media`, before any read.
        let mode = request.mode().map_err(Refusal::invalid)?;
        let descriptors = request.media == Some(read::MediaMode::Descriptors);
        if request.view == Some(read::ReadView::Model) {
            return Err(Refusal::invalid("view"));
        }
        if request.limit == Some(0) {
            return Err(Refusal::invalid("limit"));
        }
        let limit = request.limit.unwrap_or(DEFAULT_LIMIT).min(MAX_LIMIT);
        let cap = request.max_bytes.unwrap_or(DEFAULT_BYTES).min(MAX_BYTES) as usize;
        let (root, session, agent) = binding.coordinates()?;
        let session = session_ref(root, session, agent);
        let (snapshot, sources) = self.store.with_read(|conn| {
            let state = snapshot(conn, binding)?;
            let lineage = state.as_ref().filter(|s| s.last.is_some()).map(|s| s.lineage.as_str());
            if request.lineage_id.as_deref().is_some_and(|id| Some(id) != lineage) {
                return Ok(Err(Refusal::new(errors::LINEAGE_CHANGED)));
            }
            let Some(state) = state.filter(|s| s.last.is_some()) else {
                return Ok(if matches!(mode, read::ReadMode::After { .. }) { Err(Refusal::new(errors::UNKNOWN_MID)) } else { Ok((None, Vec::new())) });
            };
            let from = match mode {
                read::ReadMode::Tail => 0,
                read::ReadMode::Range { from_ordinal } => from_ordinal,
                read::ReadMode::After { mid, .. } => {
                    let ordinal = conn.query_row("SELECT ordinal FROM cc_step_source WHERE lineage_id = ?1 AND mid = ?2", params![state.lineage, mid], |row| row.get::<_, u64>(0)).optional()?;
                    let Some(ordinal) = ordinal else { return Ok(Err(Refusal::new(errors::UNKNOWN_MID))); };
                    ordinal.saturating_add(1)
                }
            };
            let reverse = matches!(mode, read::ReadMode::Tail);
            let order = if reverse { "DESC" } else { "ASC" };
            // A descriptors page serves each message from its descriptor record, so this
            // query does not load the messages' provenance (a message without a record
            // has its provenance read once, to compute and store one).
            let body = if descriptors { "x''" } else { "provenance" };
            let mut statement = conn.prepare(&format!("SELECT ordinal, mid, {body}, admitted_at_ms FROM cc_step_source WHERE lineage_id = ?1 AND ordinal >= ?2 ORDER BY ordinal {order} LIMIT ?3"))?;
            let bound = limit + 1;
            // SQLite compares a value above i64::MAX as a real; it must not wrap
            // into a negative cursor and accidentally return the entire history.
            if from > i64::MAX as u64 { return Ok(Ok((Some(state), Vec::new()))); }
            let sources = statement.query_map(params![state.lineage, from, bound], |row| {
                #[cfg(test)]
                self.loaded.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let provenance: Vec<u8> = row.get(2)?;
                #[cfg(test)]
                self.provenance_bytes.fetch_add(provenance.len(), std::sync::atomic::Ordering::Relaxed);
                Ok(Source { ordinal: row.get(0)?, mid: row.get(1)?, provenance, admitted_at_ms: row.get(3)? })
            })?.collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(Ok((Some(state), sources)))
        }).map_err(Refusal::unavailable)??;
        let mut page = Page {
            messages: vec![],
            lineage_id: snapshot.as_ref().map(|s| s.lineage.clone()),
            next_from_ordinal: None,
        };
        let tail = matches!(mode, read::ReadMode::Tail);
        let mut bytes = 0;
        for source in sources {
            if page.messages.len() == limit as usize {
                break;
            }
            let lineage = &snapshot
                .as_ref()
                .ok_or_else(|| Refusal::new(errors::TRANSIENT))?
                .lineage;
            let message = if descriptors {
                match self.described_message(&session, lineage, source) {
                    Ok(message) => message,
                    // An over-budget message is refused on the page it would start, so
                    // the messages before it are still served.
                    Err(refusal)
                        if refusal.code == errors::REPLY_TOO_LARGE && !page.messages.is_empty() =>
                    {
                        break
                    }
                    Err(mut refusal) => {
                        if let Some(subject) = refusal
                            .detail
                            .as_mut()
                            .and_then(|detail| detail.get_mut("subject"))
                        {
                            subject["session"] = json!(binding.identity.session);
                        }
                        return Err(refusal);
                    }
                }
            } else {
                self.message(&session, lineage, source)?
            };
            let size = encode(&message)?.len();
            if !page.messages.is_empty() && bytes + size > cap {
                break;
            }
            // Each described message fits its fixed budget, so a descriptors page stops
            // before a message that would take the complete page past the frame instead
            // of refusing the page.
            if descriptors
                && !page.messages.is_empty()
                && bytes + size + PAGE_ENVELOPE_ROOM + subc_protocol::HEADER_LEN > FRAME_LIMIT
            {
                break;
            }
            bytes += size;
            page.messages.push(message);
        }
        if tail {
            page.messages.reverse();
        }
        // The page is measured as the frame carries it: wrapped in the reply envelope,
        // encoded again, with the frame header. A page over the frame drops its message
        // farthest from where the read started (a tail read keeps its newest messages)
        // until it fits; a single message that still does not fit is refused.
        let encoded = loop {
            page.next_from_ordinal = match (page.messages.last(), &snapshot) {
                (Some(last), Some(snapshot)) if Some(last.ordinal) < snapshot.last => {
                    Some(last.ordinal + 1)
                }
                _ => None,
            };
            let encoded = encode(&page)?;
            let frame_bytes = super::wire::reply_bytes(&encoded)
                .map_err(Refusal::unavailable)?
                .len()
                + subc_protocol::HEADER_LEN;
            if frame_bytes <= FRAME_LIMIT {
                break encoded;
            }
            if page.messages.len() <= 1 {
                let mut refusal = Refusal::new(errors::REPLY_TOO_LARGE);
                refusal.detail = Some(
                    json!({"bytes": frame_bytes, "limit": FRAME_LIMIT, "subject": {"kind": "message", "session": binding.identity.session, "ordinal": page.messages.first().map(|m| m.ordinal)}}),
                );
                return Err(refusal);
            }
            if tail {
                page.messages.remove(0);
            } else {
                page.messages.pop();
            }
        };
        #[cfg(feature = "replay-harness")]
        {
            // Count only successful pages, including the highest ordinal actually
            // returned, so a replay can distinguish catch-up reads from notices.
            let mut reads = self.replay_reads.lock().unwrap();
            let (count, through) = reads.entry(session).or_default();
            *count += 1;
            *through = (*through).max(page.messages.last().map(|message| message.ordinal));
        }
        Ok(encoded)
    }
}
