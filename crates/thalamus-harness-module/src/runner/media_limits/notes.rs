use cortexkit_role_compaction::view::{EditOp, View};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};

use super::{Answer, Ask, Inventory, Phase, Runner, SessionRecord, ENABLED};
use crate::runner::Refusal;
use serde_json::{json, Value};

/// A durable text replacement the host applies at a message's image index or
/// at a tool result's content index.
#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
pub struct MediaNote {
    pub(crate) mid: String,
    pub(crate) part: String,
    pub(crate) note: String,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
struct StoredNote {
    #[serde(flatten)]
    wire: MediaNote,
    digest: String,
    // A view names the part in the mapped transcript, which can use a different
    // index than the hook uses for the same image in a model request.
    view_part: String,
}

#[derive(Deserialize)]
struct NoteState {
    lineage: String,
    history_version: u64,
    #[serde(default)]
    media_notes: Vec<StoredNote>,
}

fn read(conn: &Connection, reference: &str) -> rusqlite::Result<Option<NoteState>> {
    let raw: Option<String> = conn
        .query_row(
            "SELECT json_object('lineage',json_extract(record,'$.lineage'),
                          'history_version',coalesce(json_extract(record,'$.history_version'),0),
                          'media_notes',json(coalesce(json_extract(record,'$.media_notes'),'[]')))
             FROM harness_runner_session WHERE session_ref=?1
               AND json_extract(record,'$.ended_reason') IS NULL
               AND json_extract(record,'$.expired_at') IS NULL",
            [reference],
            |row| row.get(0),
        )
        .optional()?;
    raw.map(|raw| serde_json::from_str(&raw).map_err(conversion))
        .transpose()
}

fn conversion(error: serde_json::Error) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(error))
}

fn write(conn: &Connection, reference: &str, notes: &[StoredNote]) -> rusqlite::Result<()> {
    if notes.is_empty() {
        conn.execute(
            "UPDATE harness_runner_session SET record=json_remove(record,'$.media_notes') WHERE session_ref=?1",
            [reference],
        )?;
    } else {
        conn.execute(
            "UPDATE harness_runner_session SET record=json_set(record,'$.media_notes',json(?2)) WHERE session_ref=?1",
            params![reference, serde_json::to_string(notes).map_err(conversion)?],
        )?;
    }
    Ok(())
}

fn removed(
    conn: &Connection,
    reference: &str,
    lineage: &str,
    view: &View,
    note: &StoredNote,
) -> rusqlite::Result<bool> {
    for edit in &view.edits {
        match &edit.op {
            EditOp::Cut { through } => {
                let cut = conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM harness_runner_entry AS note
                        JOIN harness_runner_entry AS cut USING(session_ref,lineage)
                        WHERE note.session_ref=?1 AND note.lineage=?2 AND note.mid=?3
                        AND cut.mid=?4 AND note.ordinal<=cut.ordinal)",
                    params![reference, lineage, note.wire.mid, through],
                    |row| row.get::<_, bool>(0),
                )?;
                if cut {
                    return Ok(true);
                }
            }
            EditOp::Drop { mid, part }
                if mid == &note.wire.mid
                    && part.as_ref().is_none_or(|part| part == &note.view_part) =>
            {
                return Ok(true);
            }
            EditOp::Replace {
                mid,
                part,
                field,
                value,
                ..
            } if mid == &note.wire.mid && part == &note.view_part => {
                match super::Location::parse(&note.wire.part) {
                    Some(super::Location::Call(_, index)) => {
                        // Editing text or inputs leaves a tool's attachments in place.
                        if field == "attachments"
                            && !value.as_array().is_some_and(|ids| {
                                ids.iter().any(|id| id == index.to_string().as_str())
                            })
                        {
                            return Ok(true);
                        }
                    }
                    _ => return Ok(true),
                }
            }
            _ => {}
        }
    }
    Ok(false)
}

/// Remove notes at the transaction that publishes a view, before any render can see it.
pub(crate) fn prune_media_notes(
    conn: &Connection,
    reference: &str,
    view: &View,
) -> rusqlite::Result<()> {
    if !ENABLED || view.edits.is_empty() {
        return Ok(());
    }
    let Some(state) = read(conn, reference)? else {
        return Ok(());
    };
    let count = state.media_notes.len();
    let mut kept = Vec::with_capacity(count);
    for note in state.media_notes {
        if !removed(conn, reference, &state.lineage, view, &note)? {
            kept.push(note);
        }
    }
    if kept.len() != count {
        write(conn, reference, &kept)?;
    }
    Ok(())
}

impl Runner {
    /// Validated notes for a full host render of this session. A note never substitutes
    /// for a different image, even if the host reused the same message and part IDs.
    pub(crate) async fn media_notes(&self, reference: &str) -> Vec<MediaNote> {
        if !ENABLED {
            return Vec::new();
        }
        let Ok(Some(state)) = self.store.read(reference, |tx| read(tx.tx, reference)) else {
            return Vec::new();
        };
        if state.media_notes.is_empty() {
            return Vec::new();
        }
        let Ok(Some(session)) = self.session(reference) else {
            return Vec::new();
        };
        if state.lineage != session.lineage || state.history_version != session.history_version {
            return Vec::new();
        }
        let ask = Ask {
            phase: Phase::Fallback,
            media_over: Vec::new(),
            inventory: state
                .media_notes
                .iter()
                .map(|note| Inventory {
                    mid: note.wire.mid.clone(),
                    part: note.wire.part.clone(),
                    wire_bytes: 0,
                    digest: None,
                })
                .collect(),
            request_bytes: 0,
        };
        let Ok(candidates) = self
            .collect_media_candidates(
                reference,
                &session,
                &ask,
                &mut super::indexed::ReadBudget::new(usize::MAX),
            )
            .await
        else {
            return Vec::new();
        };
        let digests: std::collections::HashMap<_, _> = candidates
            .into_iter()
            .filter_map(|c| {
                Some((
                    (c.item.mid.as_str(), c.item.part.as_str()),
                    c.content?.digest(),
                ))
            })
            .collect();
        let Ok(Some(current)) = self.store.read(reference, |tx| read(tx.tx, reference)) else {
            return Vec::new();
        };
        if current.lineage != state.lineage || current.history_version != state.history_version {
            return Vec::new();
        }
        let current: std::collections::HashSet<_> = current.media_notes.into_iter().collect();
        state.media_notes.into_iter().filter_map(|note| {
            if !current.contains(&note) {
                // A view could have taken out this part while the host read was in flight.
                return None;
            }
            if digests.get(&(note.wire.mid.as_str(), note.wire.part.as_str())) != Some(&note.digest) {
                tracing::warn!(target: "compaction", session = reference, mid = note.wire.mid, part = note.wire.part,
                    "stored image no longer matches its media note");
                return None;
            }
            Some(note.wire)
        }).collect()
    }

    pub(crate) async fn answer_media_notes_if_full(&self, reference: &str, answer: &mut Value) {
        if answer["held"]["same"] == true
            || (answer.get("plan").is_none_or(Value::is_null)
                && answer.get("ride_plan").is_none_or(Value::is_null))
        {
            return;
        }
        let notes = self.media_notes(reference).await;
        if !notes.is_empty() {
            answer["media_notes"] = json!(notes);
        }
    }

    pub(super) fn record_media_notes(
        &self,
        reference: &str,
        session: &SessionRecord,
        answer: &Answer,
    ) -> Result<bool, Refusal> {
        let Answer::Replace { media_replacements } = answer else {
            return Ok(true);
        };
        Ok(self.store.write(reference, |tx| {
            let Some(mut state) = read(tx.tx, reference)? else {
                return Ok(false);
            };
            if state.lineage != session.lineage || state.history_version != session.history_version
            {
                return Ok(false);
            }
            let view: Option<String> = tx.tx.query_row(
                "SELECT views -> '$.applied' FROM runner_compaction_session WHERE session_ref=?1",
                [reference],
                |row| row.get::<_, Option<String>>(0),
            ).optional()?.flatten();
            let view: Option<View> = view
                .as_deref()
                .map(serde_json::from_str)
                .transpose()
                .map_err(conversion)?
                .flatten();
            for replacement in media_replacements {
                let note = StoredNote {
                    wire: MediaNote {
                        mid: replacement.mid.clone(),
                        part: replacement.part.clone(),
                        note: replacement.note.clone(),
                    },
                    digest: replacement.digest.clone(),
                    view_part: replacement.view_part.clone(),
                };
                if let Some(view) = &view {
                    if removed(tx.tx, reference, &state.lineage, view, &note)? {
                        return Ok(false);
                    }
                }
                state
                    .media_notes
                    .retain(|old| old.wire.mid != note.wire.mid || old.wire.part != note.wire.part);
                state.media_notes.push(note);
            }
            write(tx.tx, reference, &state.media_notes)?;
            tx.keep_answer_here(&json!(answer), session.plan_identity.as_deref(), self.now())?;
            Ok(true)
        })?)
    }
}
