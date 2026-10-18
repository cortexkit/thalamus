use super::*;
use thalamus_harness::read_surface::{self as surface, *};
impl Runner {
    async fn public_rows(&self, handle: &SessionHandle) -> Result<Vec<Value>, ReadError> {
        let base = format!(
            "/api/session/{}/message?limit=200",
            http::segment(&handle.native_id.0)
        );
        let mut rows = Vec::new();
        let mut cursor: Option<String> = None;
        for _ in 0..100 {
            let path = cursor.as_ref().map_or_else(
                || base.clone(),
                |c| format!("{base}&cursor={}", http::segment(c)),
            );
            let value = self
                .inner
                .http
                .history_json(&path, self.inner.options.http_timeout)
                .await
                .map_err(|_| ReadError::TransportUnavailable)?
                .ok_or(ReadError::SessionGone)?;
            let next = value["cursor"]["next"].as_str().map(str::to_owned);
            let page = value["data"]
                .as_array()
                .ok_or(ReadError::TransportUnavailable)?;
            if page
                .iter()
                .any(|r| !r["id"].is_string() || !r["type"].is_string())
            {
                return Err(ReadError::TransportUnavailable);
            }
            rows.extend(page.iter().cloned());
            if page.len() < 200 || next.is_none() {
                rows.reverse();
                return Ok(rows);
            }
            if next == cursor {
                return Err(ReadError::TransportUnavailable);
            }
            cursor = next;
        }
        Err(ReadError::TransportUnavailable)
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
            &crate::history_projection::project(&rows, true)?,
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
        let rows = self.public_rows(handle).await?;
        let status = self
            .read_status(handle)
            .await
            .map_err(|_| ReadError::TransportUnavailable)?;
        let (last_turn, result_text) = crate::history_projection::finished(&rows, true);
        let entries = crate::history_projection::project(&rows, true)?;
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
            todos: None,
            usage_total: total_usage(entries.iter().map(|(_, e)| e)),
        })
    }
}
