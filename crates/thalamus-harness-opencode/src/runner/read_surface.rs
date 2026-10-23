use super::*;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use serde::{Deserialize, Serialize};

#[derive(Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ManagementCursor {
    session: String,
    before: Option<String>,
    projection: Option<String>,
}
use thalamus_harness::read_surface::{self as surface, *};
#[path = "pages.rs"]
mod pages;
impl Runner {
    async fn public_rows(
        &self,
        handle: &SessionHandle,
        before: Option<&str>,
    ) -> Result<(Vec<Value>, bool), ReadError> {
        let mut path = format!(
            "/session/{}/message?limit=51",
            http::segment(&handle.native_id.0)
        );
        if let Some(before) = before {
            path.push_str(&format!("&before={}", http::segment(before)));
        }
        let value = self
            .inner
            .http
            .history_json(&path, self.inner.options.http_timeout)
            .await
            .map_err(|_| ReadError::TransportUnavailable)?
            .ok_or(ReadError::SessionGone)?;
        let mut rows = value
            .as_array()
            .ok_or(ReadError::TransportUnavailable)?
            .clone();
        if rows.iter().any(|row| {
            row["info"]["sessionID"] != handle.native_id.0
                || row["info"]["id"].as_str().is_none_or(str::is_empty)
                || row["info"]["time"]["created"].as_u64().is_none()
                || !row["parts"].is_array()
        }) {
            return Err(ReadError::TransportUnavailable);
        }
        let more = rows.len() > 50;
        if more {
            rows.remove(0);
        }
        Ok((rows, more))
    }
    pub(super) async fn public_read(
        &self,
        handle: &SessionHandle,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<Page, ReadError> {
        if limit == 0 {
            return Err(ReadError::InvalidLimit);
        }
        let lock = self.session(handle).map_err(|_| ReadError::NotAdmitted)?;
        let state = lock.lock().await;
        if state.checkpoint.handle != *handle {
            return Err(ReadError::NotAdmitted);
        }
        let parsed = cursor
            .and_then(|text| URL_SAFE_NO_PAD.decode(text).ok())
            .and_then(|bytes| serde_json::from_slice::<ManagementCursor>(&bytes).ok())
            .filter(|c| c.session == handle.native_id.0);
        let reset = cursor.is_some() && parsed.is_none();
        let mut position = parsed.unwrap_or_else(|| ManagementCursor {
            session: handle.native_id.0.clone(),
            ..Default::default()
        });
        let (rows, more) = self.public_rows(handle, position.before.as_deref()).await?;
        if position.before.is_none() {
            if let Some(last) = rows.last() {
                let id = format!(
                    "{}\0",
                    last["info"]["id"]
                        .as_str()
                        .ok_or(ReadError::TransportUnavailable)?
                );
                position.before = Some(
                    URL_SAFE_NO_PAD.encode(
                        serde_json::to_vec(&serde_json::json!({
                            "id":id, "time":last["info"]["time"]["created"]
                        }))
                        .map_err(|_| ReadError::TransportUnavailable)?,
                    ),
                );
            }
        }
        let projected = crate::history_projection::project(&rows, false)?;
        let mut page = surface::page(
            &handle.native_id.0,
            &projected,
            position.projection.as_deref(),
            limit,
        )?;
        let consumed = page
            .next_cursor
            .as_deref()
            .and_then(|c| c.split(':').nth(1))
            .and_then(|n| n.parse::<usize>().ok())
            .unwrap_or(0);
        let next = if consumed < projected.len() {
            position.projection = page.next_cursor.clone();
            true
        } else if more {
            let oldest = rows.first().ok_or(ReadError::TransportUnavailable)?;
            position.before = Some(
                URL_SAFE_NO_PAD.encode(
                    serde_json::to_vec(&serde_json::json!({
                        "id": oldest["info"]["id"], "time": oldest["info"]["time"]["created"]
                    }))
                    .map_err(|_| ReadError::TransportUnavailable)?,
                ),
            );
            position.projection = None;
            true
        } else {
            false
        };
        page.next_cursor = next.then(|| {
            URL_SAFE_NO_PAD.encode(serde_json::to_vec(&position).expect("cursor is JSON"))
        });
        page.reset |= reset;
        Ok(page)
    }
    pub(super) async fn public_status(&self, handle: &SessionHandle) -> Result<Status, ReadError> {
        let lock = self.session(handle).map_err(|_| ReadError::NotAdmitted)?;
        let state = lock.lock().await;
        if state.checkpoint.handle != *handle {
            return Err(ReadError::NotAdmitted);
        }
        // Read history first: completion after this snapshot is picked up on the next read,
        // never inferred from idle alone while the final message is still being stored.
        let (rows, _) = self.public_rows(handle, None).await?;
        let status = self
            .read_status(handle)
            .await
            .map_err(|_| ReadError::TransportUnavailable)?;
        let (last_turn, result_text) = crate::history_projection::finished(&rows, false);
        // OpenCode's session todo endpoint returns the todo list it persisted, in order, as
        // content/status rows (OpenCode 1.18.35 session.ts:156-167 and todo.ts:59-72).
        let todos = self
            .inner
            .http
            .json(
                "GET",
                &format!("/session/{}/todo", http::segment(&handle.native_id.0)),
                None,
                self.inner.options.http_timeout,
            )
            .await
            .map_err(|_| ReadError::TransportUnavailable)?;
        let todos = todos
            .map(|value| {
                value
                    .as_array()
                    .ok_or(ReadError::TransportUnavailable)?
                    .iter()
                    .map(|todo| {
                        Ok(Todo {
                            text: todo["content"]
                                .as_str()
                                .ok_or(ReadError::TransportUnavailable)?
                                .into(),
                            status: todo["status"]
                                .as_str()
                                .ok_or(ReadError::TransportUnavailable)?
                                .into(),
                        })
                    })
                    .collect::<Result<Vec<_>, ReadError>>()
            })
            .transpose()?;
        Ok(Status {
            state: match status {
                SessionStatus::Idle => State::Idle,
                SessionStatus::Busy => State::Busy,
                SessionStatus::Closed => State::Closed,
                SessionStatus::Uncertain => State::Open,
            },
            ended_reason: None,
            last_turn,
            result_text,
            todos,
            // A bounded page cannot establish a session-wide usage total.
            usage_total: None,
        })
    }
}
