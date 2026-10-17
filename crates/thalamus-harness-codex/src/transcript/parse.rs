//! Decodes rollout lines one at a time, accepting only the row and event types
//! observed in rollout files written by codex-cli 0.144.0.

use super::{
    Compaction, Event, Result, Row, RowKind, SessionMeta, SkippedRow, TranscriptError, TurnEnd,
    TurnSpan, CLI_VERSION, HISTORY_MODE,
};
use serde_json::{Map, Value};

/// Accumulates rows in file order, tracking which turn is open.
#[derive(Default)]
pub(super) struct RowReader {
    pub(super) meta: Option<SessionMeta>,
    pub(super) rows: Vec<Row>,
    pub(super) skipped: Vec<SkippedRow>,
    pub(super) turns: Vec<TurnSpan>,
    /// Index into `turns` of the turn whose `task_started` has no end yet.
    open: Option<usize>,
}

impl RowReader {
    /// Reads the complete line `index` (zero-based) starting at byte `offset`.
    /// `text` excludes the newline; `len` includes it.
    pub(super) fn push(&mut self, index: u64, offset: u64, len: u64, text: &[u8]) -> Result<()> {
        let line = index + 1;
        let malformed = |reason: String| TranscriptError::Malformed { line, reason };
        let value: Value = serde_json::from_slice(text)
            .map_err(|error| malformed(format!("not JSON: {error}")))?;
        let object = value
            .as_object()
            .ok_or_else(|| malformed("row is not an object".into()))?;
        let row_type = required_str(object, "type").map_err(malformed)?;
        let timestamp = required_str(object, "timestamp").map_err(malformed)?;
        let payload = object
            .get("payload")
            .and_then(Value::as_object)
            .ok_or_else(|| malformed("payload is not an object".into()))?;

        if self.meta.is_none() {
            if row_type != "session_meta" {
                return Err(TranscriptError::MissingSessionMeta {
                    found: row_type.to_string(),
                });
            }
            self.meta = Some(session_meta(line, payload)?);
        } else if row_type == "session_meta" {
            return Err(TranscriptError::RepeatedSessionMeta { line });
        }

        let (kind, own_turn) = match row_type {
            "session_meta" => (RowKind::SessionMeta, None),
            "world_state" => (RowKind::WorldState, None),
            "turn_context" => (
                RowKind::TurnContext,
                Some(required_str(payload, "turn_id").map_err(malformed)?),
            ),
            "response_item" => {
                let item_type = required_str(payload, "type").map_err(malformed)?;
                let role = optional_str(payload, "role").map_err(malformed)?;
                let turn = match payload.get("internal_chat_message_metadata_passthrough") {
                    Some(Value::Object(meta)) => {
                        optional_str(meta, "turn_id").map_err(malformed)?
                    }
                    _ => None,
                };
                (
                    RowKind::ResponseItem {
                        item_type: item_type.to_string(),
                        role: role.map(str::to_string),
                    },
                    turn,
                )
            }
            "compacted" => (
                RowKind::Compacted(compaction(index, offset, payload).map_err(malformed)?),
                None,
            ),
            "event_msg" => {
                let subtype = required_str(payload, "type").map_err(malformed)?;
                match self.event(line, subtype, payload)? {
                    Some(decoded) => decoded,
                    None => {
                        self.skipped.push(SkippedRow {
                            index,
                            offset,
                            row_type: row_type.to_string(),
                            subtype: subtype.to_string(),
                        });
                        return Ok(());
                    }
                }
            }
            other => {
                return Err(TranscriptError::UnsupportedCriticalRow {
                    line,
                    row_type: other.to_string(),
                })
            }
        };

        // Turn lifecycle events open and close turns; every other row is
        // attributed to the turn it names or, failing that, the open turn.
        let turn_id = match (&kind, own_turn) {
            (RowKind::Event(Event::TaskStarted), Some(turn)) => {
                self.turns.push(TurnSpan {
                    turn_id: turn.to_string(),
                    started_row: index,
                    end: TurnEnd::Open,
                });
                self.open = Some(self.turns.len() - 1);
                Some(turn.to_string())
            }
            (
                RowKind::Event(event @ (Event::TaskComplete | Event::TurnAborted { .. })),
                Some(turn),
            ) => {
                let open = self
                    .open
                    .take()
                    .filter(|open| self.turns[*open].turn_id == turn)
                    .ok_or_else(|| {
                        malformed(format!("turn {turn} ended but was not the open turn"))
                    })?;
                self.turns[open].end = match event {
                    Event::TurnAborted { reason } => TurnEnd::Aborted {
                        row: index,
                        reason: reason.clone(),
                    },
                    _ => TurnEnd::Completed { row: index },
                };
                Some(turn.to_string())
            }
            (_, Some(turn)) => Some(turn.to_string()),
            (_, None) => self.open.map(|open| self.turns[open].turn_id.clone()),
        };

        self.rows.push(Row {
            index,
            offset,
            len,
            timestamp: timestamp.to_string(),
            turn_id,
            kind,
        });
        Ok(())
    }

    /// Decodes an `event_msg` payload. `Ok(None)` means an unknown subtype that
    /// is safe to skip.
    fn event<'a>(
        &self,
        line: u64,
        subtype: &str,
        payload: &'a Map<String, Value>,
    ) -> Result<Option<(RowKind, Option<&'a str>)>> {
        let malformed = |reason: String| TranscriptError::Malformed { line, reason };
        let turn = || required_str(payload, "turn_id").map_err(malformed);
        let event = match subtype {
            "task_started" => (Event::TaskStarted, Some(turn()?)),
            "task_complete" => (Event::TaskComplete, Some(turn()?)),
            "turn_aborted" => (
                Event::TurnAborted {
                    reason: optional_str(payload, "reason")
                        .map_err(malformed)?
                        .map(str::to_string),
                },
                Some(turn()?),
            ),
            "user_message" => (
                Event::UserMessage {
                    client_id: optional_str(payload, "client_id")
                        .map_err(malformed)?
                        .map(str::to_string),
                    message: required_str(payload, "message")
                        .map_err(malformed)?
                        .to_string(),
                },
                None,
            ),
            "agent_message" => (Event::AgentMessage, None),
            "token_count" => (Event::TokenCount, None),
            "context_compacted" => (Event::ContextCompacted, None),
            // Codex removes earlier turns from model history when it replays
            // this event; skipping it would misreport what the model saw.
            "thread_rolled_back" => {
                return Err(TranscriptError::UnsupportedCriticalRow {
                    line,
                    row_type: format!("event_msg:{subtype}"),
                })
            }
            _ => return Ok(None),
        };
        Ok(Some((RowKind::Event(event.0), event.1)))
    }
}

fn session_meta(line: u64, payload: &Map<String, Value>) -> Result<SessionMeta> {
    let malformed = |reason: String| TranscriptError::Malformed { line, reason };
    let text = |key| {
        optional_str(payload, key)
            .map(|value| value.map(str::to_string))
            .map_err(malformed)
    };
    // The version is checked before any other field so that a future format is
    // refused by its version rather than by whichever field changed first.
    let cli_version = required_str(payload, "cli_version").map_err(malformed)?;
    if cli_version != CLI_VERSION {
        return Err(TranscriptError::UnsupportedVersion {
            found: cli_version.to_string(),
        });
    }
    let history_mode = required_str(payload, "history_mode").map_err(malformed)?;
    if history_mode != HISTORY_MODE {
        return Err(TranscriptError::UnsupportedHistoryMode {
            found: history_mode.to_string(),
        });
    }
    let window_id = match payload.get("context_window") {
        Some(Value::Object(window)) => optional_str(window, "window_id")
            .map_err(malformed)?
            .map(str::to_string),
        _ => None,
    };
    Ok(SessionMeta {
        thread_id: required_str(payload, "id").map_err(malformed)?.to_string(),
        session_id: text("session_id")?,
        cli_version: cli_version.to_string(),
        history_mode: history_mode.to_string(),
        window_id,
        model_provider: text("model_provider")?,
        cwd: text("cwd")?,
    })
}

fn compaction(
    index: u64,
    offset: u64,
    payload: &Map<String, Value>,
) -> std::result::Result<Compaction, String> {
    required_str(payload, "message")?;
    let replacement_items = match payload.get("replacement_history") {
        None | Some(Value::Null) => None,
        Some(Value::Array(items)) => Some(items.len()),
        Some(_) => return Err("replacement_history is not an array".into()),
    };
    let window_number = match payload.get("window_number") {
        None | Some(Value::Null) => None,
        Some(value) => Some(
            value
                .as_u64()
                .ok_or_else(|| "window_number is not an unsigned integer".to_string())?,
        ),
    };
    let text = |key| optional_str(payload, key).map(|value| value.map(str::to_string));
    Ok(Compaction {
        row: index,
        offset,
        replacement_items,
        window_number,
        window_id: text("window_id")?,
        previous_window_id: text("previous_window_id")?,
        first_window_id: text("first_window_id")?,
    })
}

fn required_str<'a>(
    object: &'a Map<String, Value>,
    key: &str,
) -> std::result::Result<&'a str, String> {
    object
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| format!("{key} is missing or not a string"))
}

fn optional_str<'a>(
    object: &'a Map<String, Value>,
    key: &str,
) -> std::result::Result<Option<&'a str>, String> {
    match object.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => Ok(Some(value)),
        Some(_) => Err(format!("{key} is not a string")),
    }
}
