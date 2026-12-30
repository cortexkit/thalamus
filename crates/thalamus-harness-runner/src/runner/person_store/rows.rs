use super::{layout::Layout, projection, Error, RawMessage};
use crate::agent_streams::records::record;
use crate::runner::import::opencode_rows::hydrate_with_inline;
use rusqlite::{params, Connection};
use serde_json::Value;

pub(super) struct Stored {
    id: String,
    kind: String,
    seq: i64,
    data: String,
}

pub(super) fn stored(row: &rusqlite::Row<'_>) -> rusqlite::Result<Stored> {
    #[cfg(test)]
    super::tests::count_row();
    Ok(Stored {
        id: row.get(0)?,
        kind: row.get(1)?,
        seq: row.get(2)?,
        data: row.get(3)?,
    })
}

pub(super) fn hydrate(
    conn: &Connection,
    layout: &Layout,
    session: &str,
    Stored {
        id,
        kind,
        seq,
        data,
    }: Stored,
) -> crate::host_db::Result<RawMessage> {
    if !matches!(
        kind.as_str(),
        "user"
            | "assistant"
            | "synthetic"
            | "system"
            | "skill"
            | "shell"
            | "idle"
            | "compaction"
            | "agent-switched"
            | "model-switched"
            | "location-switched"
    ) {
        return Err(Error::new(
            "opencode_row_unsupported",
            format!("{id}: message type {kind}"),
        )
        .into());
    }
    let row_error = |detail: &str| Error::new("opencode_row_unreadable", format!("{id}: {detail}"));
    let body: Value = serde_json::from_str(&data).map_err(|_| row_error("invalid message JSON"))?;
    if !body.is_object() || body.get("id").is_some() || body.get("type").is_some() {
        return Err(row_error("invalid message envelope").into());
    }
    let finished = match kind.as_str() {
        "assistant" | "shell" => body["time"]["completed"].is_number(),
        "compaction" => body["status"] != "running",
        _ => true,
    };
    let envelope = String::from_utf8(record(&id, &kind, &data))
        .map_err(|_| row_error("invalid message text"))?;
    let envelope = if kind == "assistant" {
        let mut query = conn.prepare_cached(
            "SELECT type, data FROM session_part WHERE session_id=?1 AND message_id=?2 ORDER BY ordinal"
        )?;
        let mut rows = query.query(params![session, id])?;
        let mut parts = Vec::new();
        while let Some(row) = rows.next()? {
            let part_kind: String = row.get(0)?;
            if !matches!(part_kind.as_str(), "text" | "reasoning" | "tool") {
                return Err(Error::new(
                    "opencode_row_unsupported",
                    format!("{id}: part type {part_kind}"),
                )
                .into());
            }
            let part: String = row.get(1)?;
            let value: Value =
                serde_json::from_str(&part).map_err(|_| row_error("invalid part JSON"))?;
            if value["type"].as_str() != Some(&part_kind) {
                return Err(row_error("part type disagrees with its column").into());
            }
            parts.push(part);
        }
        hydrate_with_inline(&envelope, &parts).map_err(|_| row_error("invalid split message"))?
    } else {
        envelope
    };
    let json = match projection::message(conn, layout, &kind, &envelope) {
        Ok(json) => Ok(json),
        Err(projection::Failure::Media(error)) => Err(error),
        Err(projection::Failure::Shape(detail)) => return Err(row_error(&detail).into()),
        Err(projection::Failure::Storage(error)) => return Err(error),
    };
    Ok(RawMessage {
        id,
        seq,
        kind,
        json,
        finished,
    })
}
