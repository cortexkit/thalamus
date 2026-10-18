use super::*;
use thalamus_harness::read_surface::{self as surface, *};
impl Runner {
    async fn public_rows(&self, handle: &SessionHandle) -> Result<Vec<Value>, ReadError> {
        let value = self
            .inner
            .http
            .history_json(
                &format!("/session/{}/message", http::segment(&handle.native_id.0)),
                self.inner.options.http_timeout,
            )
            .await
            .map_err(|_| ReadError::TransportUnavailable)?
            .ok_or(ReadError::SessionGone)?;
        let rows = value.as_array().ok_or(ReadError::TransportUnavailable)?;
        if rows.iter().any(|r| {
            r["info"]["sessionID"] != handle.native_id.0
                || !r["info"]["id"].is_string()
                || !r["parts"].is_array()
        }) {
            return Err(ReadError::TransportUnavailable);
        }
        Ok(rows.clone())
    }
    pub(super) async fn public_read(
        &self,
        handle: &SessionHandle,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<Page, ReadError> {
        let lock = self.session(handle).map_err(|_| ReadError::NotAdmitted)?;
        let state = lock.lock().await;
        if state.checkpoint.handle != *handle {
            return Err(ReadError::NotAdmitted);
        }
        let rows = self.public_rows(handle).await?;
        surface::page(
            &handle.native_id.0,
            &crate::history_projection::project(&rows, false)?,
            cursor,
            limit,
        )
    }
    pub(super) async fn public_status(&self, handle: &SessionHandle) -> Result<Status, ReadError> {
        let lock = self.session(handle).map_err(|_| ReadError::NotAdmitted)?;
        let state = lock.lock().await;
        if state.checkpoint.handle != *handle {
            return Err(ReadError::NotAdmitted);
        }
        // Read history first: completion after this snapshot is picked up on the next read,
        // never inferred from idle alone while the final message is still being stored.
        let rows = self.public_rows(handle).await?;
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
        let entries = crate::history_projection::project(&rows, false)?;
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
            usage_total: total_usage(entries.iter().map(|(_, e)| e)),
        })
    }
}
