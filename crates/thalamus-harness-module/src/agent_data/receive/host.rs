use super::{digest_mismatch, failed, unavailable, ErrorBody};
use crate::agent_streams::{restore::Replay, server::client_version};
use serde_json::{value::RawValue, Value};
use std::{collections::BTreeMap, sync::Arc};
use thalamus_harness_opencode::v2::Client;

#[async_trait::async_trait]
pub(crate) trait Host: Send + Sync {
    async fn connect(&self) -> Result<Arc<dyn Server>, ErrorBody>;
}

#[async_trait::async_trait]
impl Host for crate::opencode2::Opencode2Host {
    async fn connect(&self) -> Result<Arc<dyn Server>, ErrorBody> {
        self.running_client()
            .await
            .map(|client| client as Arc<dyn Server>)
            .ok_or_else(|| unavailable("the shared OpenCode 2 heads server is not running"))
    }
}

#[async_trait::async_trait]
pub(crate) trait Server: Send + Sync {
    async fn version(&self) -> Result<String, ErrorBody>;
    async fn session_info(&self, native: &str) -> Result<Option<Value>, ErrorBody>;
    async fn import(&self, body: Vec<u8>) -> Result<Value, ErrorBody>;
    async fn messages(
        &self,
        native: &str,
        cursor: Option<&str>,
    ) -> Result<(Vec<Box<RawValue>>, Option<String>), ErrorBody>;
}

#[async_trait::async_trait]
impl Server for Client {
    async fn version(&self) -> Result<String, ErrorBody> {
        client_version(self).await.map_err(server_error)
    }

    async fn session_info(&self, native: &str) -> Result<Option<Value>, ErrorBody> {
        self.session(native).await.map_err(server_error)
    }

    async fn import(&self, body: Vec<u8>) -> Result<Value, ErrorBody> {
        self.session_import(body)
            .await
            .map_err(|error| match error {
                thalamus_harness_opencode::http::ClientError::Gone => failed(
                    "opencode_import_route_missing",
                    "the running OpenCode server does not serve session import",
                ),
                other => server_error(other),
            })
    }

    async fn messages(
        &self,
        native: &str,
        cursor: Option<&str>,
    ) -> Result<(Vec<Box<RawValue>>, Option<String>), ErrorBody> {
        let (rows, cursors) = self
            .messages_text(native, cursor, 64)
            .await
            .map_err(server_error)?;
        Ok((rows, cursors["next"].as_str().map(str::to_owned)))
    }
}

fn server_error(error: impl std::fmt::Display) -> ErrorBody {
    unavailable(format!("the OpenCode 2 server could not answer: {error}"))
}

/// Verify the restored inputs to rendering, not a provider request: the receiver's plan
/// only arrives at adoption. A real OpenCode test sends under the same plan on each side
/// and compares the raw request bytes.
pub(super) async fn verify(
    server: &dyn Server,
    replay: &Replay,
    native: &str,
    folder: &str,
) -> Result<(), ErrorBody> {
    let mismatch = |reason| digest_mismatch("native_digest_mismatch", reason);
    let read = server
        .session_info(native)
        .await?
        .ok_or_else(|| mismatch("the imported OpenCode session was not found"))?;
    let expected: Value =
        serde_json::from_slice(replay.info.as_deref().expect("validated session info"))
            .map_err(|why| failed("invalid_cut_stream", why.to_string()))?;
    if read["location"]["directory"].as_str() != Some(folder)
        || normalize_info(read) != normalize_info(expected)
    {
        return Err(mismatch(
            "the imported OpenCode session info or folder differs from the cut",
        ));
    }
    let mut consumed = 0;
    let mut cursor = None;
    loop {
        let (rows, next) = server.messages(native, cursor.as_deref()).await?;
        if (next.is_some() && (rows.is_empty() || next == cursor))
            || rows.len() > replay.records.len() - consumed
        {
            return Err(mismatch(
                "the imported OpenCode history has a different length or invalid cursor",
            ));
        }
        for actual in rows {
            let (_, expected) = &replay.records[consumed];
            let expected = std::str::from_utf8(expected)
                .map_err(|why| failed("invalid_cut_stream", why.to_string()))?;
            if !same_message(expected, actual.get())
                .map_err(|why| failed("invalid_cut_stream", why.to_string()))?
            {
                return Err(mismatch(
                    "the imported OpenCode message or its tool input differs from the cut",
                ));
            }
            consumed += 1;
        }
        if next.is_none() {
            break;
        }
        cursor = next;
    }
    if consumed != replay.records.len() {
        return Err(mismatch(
            "the imported OpenCode history ended before the cut's newest message",
        ));
    }
    Ok(())
}

fn normalize_info(mut info: Value) -> Value {
    if let Some(fields) = info.as_object_mut() {
        for key in ["slug", "projectID", "location", "subpath"] {
            fields.remove(key);
        }
    }
    normalize_time(&mut info);
    info
}

fn normalize_time(value: &mut Value) {
    if let Some(time) = value.get_mut("time").and_then(Value::as_object_mut) {
        time.remove("updated");
    }
}

fn same_message(left: &str, right: &str) -> serde_json::Result<bool> {
    // The host may renumber seq and stamp time.updated. Neither changes the message
    // rendered to the model. Compare tool inputs before Value sorts their object keys.
    fn body(text: &str) -> serde_json::Result<Value> {
        let mut body: Value = serde_json::from_str(text)?;
        if let Some(fields) = body.as_object_mut() {
            fields.remove("seq");
        }
        normalize_time(&mut body);
        Ok(body)
    }
    let mut left_inputs = Vec::new();
    let mut right_inputs = Vec::new();
    inputs(left, &mut left_inputs)?;
    inputs(right, &mut right_inputs)?;
    Ok(left_inputs == right_inputs && body(left)? == body(right)?)
}

fn inputs<'a>(text: &'a str, out: &mut Vec<&'a str>) -> serde_json::Result<()> {
    match text.trim_start().as_bytes().first() {
        Some(b'{') => {
            for (key, value) in serde_json::from_str::<BTreeMap<String, &RawValue>>(text)? {
                if key == "input" {
                    out.push(value.get());
                } else {
                    inputs(value.get(), out)?;
                }
            }
        }
        Some(b'[') => {
            for value in serde_json::from_str::<Vec<&RawValue>>(text)? {
                inputs(value.get(), out)?;
            }
        }
        _ => {}
    }
    Ok(())
}
