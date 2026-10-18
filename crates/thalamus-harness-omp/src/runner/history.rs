//! Reads OMP's stored session JSONL rows. Their entry ids survive restart, whereas the
//! streaming UI's msg-N ids do not identify persisted rows (OMP design §2.2 / §5).
use super::*;
use std::collections::BTreeSet;

pub(super) fn text_of(content: &Value) -> Option<String> {
    match content {
        Value::String(text) => Some(text.clone()),
        Value::Array(parts) => parts
            .iter()
            .map(|part| {
                (part["type"] == "text")
                    .then(|| part["text"].as_str())
                    .flatten()
            })
            .collect::<Option<Vec<_>>>()
            .map(|parts| parts.concat()),
        _ => None,
    }
}
/// Read a complete snapshot from the recorded file, including after host loss. A torn
/// trailing row, wrong header or duplicate entry id cannot be used as landing evidence.
pub(super) async fn entries(state: &Session) -> Result<Vec<Value>, RunnerError> {
    let bytes = match tokio::fs::read(&state.checkpoint.native.file).await {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(_) => return Err(RunnerError::Transport),
    };
    if bytes.last() != Some(&b'\n') {
        return Err(RunnerError::InvalidResponse);
    }
    let mut rows = bytes.split(|b| *b == b'\n').filter(|row| !row.is_empty());
    let header: Value = serde_json::from_slice(rows.next().ok_or(RunnerError::InvalidResponse)?)
        .map_err(|_| RunnerError::InvalidResponse)?;
    if header["type"] != "session" || header["id"] != state.checkpoint.native.id {
        return Err(RunnerError::InvalidResponse);
    }
    let mut ids = BTreeSet::new();
    rows.map(|row| {
        let entry: Value = serde_json::from_slice(row).map_err(|_| RunnerError::InvalidResponse)?;
        let id = entry["id"]
            .as_str()
            .filter(|id| !id.is_empty())
            .ok_or(RunnerError::InvalidResponse)?;
        if !ids.insert(id.to_owned()) {
            return Err(RunnerError::InvalidResponse);
        }
        Ok(entry)
    })
    .collect()
}
pub(super) fn after<'a>(
    entries: &'a [Value],
    anchor: Option<&str>,
) -> Result<&'a [Value], RunnerError> {
    let offset = match anchor {
        Some(id) => {
            entries
                .iter()
                .position(|entry| entry["id"] == id)
                .ok_or(RunnerError::InvalidResponse)?
                + 1
        }
        None => 0,
    };
    Ok(&entries[offset..])
}
impl Runner {
    pub(super) async fn advance_cursor(&self, state: &mut Session) -> Result<(), RunnerError> {
        let Ok(entries) = entries(state).await else {
            return Ok(());
        };
        let Ok(new) = after(&entries, state.checkpoint.cursor.as_deref()) else {
            return Ok(());
        };
        for entry in new {
            let id = entry["id"].as_str().ok_or(RunnerError::InvalidResponse)?;
            if matches!(entry["type"].as_str(), Some("message" | "custom_message")) {
                self.emit(
                    state,
                    AdapterEventKind::MessageAppended {
                        message_id: MessageId(id.into()),
                        usage: None,
                    },
                )?;
            }
            state.checkpoint.cursor = Some(id.into());
        }
        self.save(state)
    }
    pub async fn transcript(
        &self,
        handle: &SessionHandle,
        cursor: Option<&TranscriptCursor>,
    ) -> Result<TranscriptPage, ReadTranscriptError> {
        let state = self
            .locked(handle)
            .await
            .map_err(|_| ReadTranscriptError::NotAdmitted)?;
        let entries = entries(&state)
            .await
            .map_err(|_| ReadTranscriptError::TransportUnavailable)?;
        let rows = after(&entries, cursor.map(|c| c.0.as_str()))
            .map_err(|_| ReadTranscriptError::InvalidCursor)?;
        let mut active = BTreeSet::new();
        let mut at = entries.last().and_then(|e| e["id"].as_str());
        while let Some(id) = at {
            if !active.insert(id) {
                return Err(ReadTranscriptError::TransportUnavailable);
            }
            at = entries
                .iter()
                .find(|e| e["id"] == id)
                .and_then(|e| e["parentId"].as_str());
        }
        let limit = self.inner.options.transcript_page_entries.max(1);
        let messages = rows
            .iter()
            .take(limit)
            .filter(|e| e["id"].as_str().is_some_and(|id| active.contains(id)))
            .filter_map(|entry| {
                let (origin, content) = match entry["type"].as_str() {
                    Some("message") if entry["message"]["role"] == "user" => {
                        (DeliveryOrigin::Person, &entry["message"]["content"])
                    }
                    Some("custom_message") if entry["customType"] == NOTICE_CUSTOM_TYPE => {
                        (DeliveryOrigin::SystemNotice, &entry["content"])
                    }
                    _ => return None,
                };
                Some(TranscriptMessage {
                    id: MessageId(entry["id"].as_str()?.into()),
                    origin,
                    bytes: text_of(content)?.into_bytes(),
                })
            })
            .collect();
        let next = (rows.len() > limit)
            .then(|| TranscriptCursor(rows[limit - 1]["id"].as_str().unwrap().into()));
        Ok(TranscriptPage { messages, next })
    }
}
