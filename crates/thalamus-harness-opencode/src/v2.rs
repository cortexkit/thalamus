//! Sessions on an OpenCode 2 server, driven over its HTTP API (`/api/...`). One server
//! hosts many sessions, so every call names its session. Routes and shapes are read from
//! OpenCode 2.2.3's `packages/protocol/src/groups/session.ts` and `message.ts`; each
//! answer arrives as `{data: ...}`.
use crate::http::{segment, ClientError, HolderEndpoint, Http, Place, ServerEndpoint};
use serde_json::{json, Value};
use std::time::Duration;

const BUDGET: Duration = Duration::from_secs(10);
/// The time available for the initial model read and one retry, including readiness.
pub const MODEL_READ_BUDGET: Duration = BUDGET.saturating_mul(2);
/// The largest page of messages one reply may carry; a larger page is asked again for
/// fewer messages.
const PAGE_BYTES: usize = 16 * 1024 * 1024;
/// The largest single message a reader takes.
const MESSAGE_BYTES: usize = 64 * 1024 * 1024;

pub struct Client {
    http: Http,
}

impl Client {
    pub fn new(endpoint: ServerEndpoint) -> Result<Self, ClientError> {
        Ok(Self {
            http: Http::new(endpoint)?,
        })
    }

    /// A client of a server its holder keeps, through the holder's host-call listener.
    pub fn through_holder(endpoint: HolderEndpoint) -> Result<Self, ClientError> {
        Ok(Self {
            http: Http::through_holder(endpoint)?,
        })
    }

    /// Wait for a place among the changes this client has under way at its holder, for
    /// changes sent with it (`*_in`).
    pub async fn place(&self) -> Place {
        self.http.place().await
    }

    /// Import a whole session through the server's own restore operation. Keep its JSON
    /// bytes unchanged: re-encoding would sort tool-input keys and change model requests.
    pub async fn session_import(&self, body: Vec<u8>) -> Result<Value, ClientError> {
        use crate::http::Mutation;
        let reply = self
            .http
            .json_bytes(
                "POST",
                Mutation::IMPORT_PATH,
                body,
                Mutation::SessionImport.budget(),
                8 * 1024 * 1024,
            )
            .await?
            .ok_or(ClientError::Gone)?;
        Ok(reply.get("data").cloned().unwrap_or(Value::Null))
    }

    /// Import the encoded session starting at byte zero of a private file.
    pub async fn session_import_file(
        &self,
        body: std::fs::File,
        len: u64,
    ) -> Result<Value, ClientError> {
        use crate::http::Mutation;
        let reply = self
            .http
            .json_file(
                Mutation::IMPORT_PATH,
                body,
                len,
                Mutation::SessionImport.budget(),
                8 * 1024 * 1024,
            )
            .await?
            .ok_or(ClientError::Gone)?;
        Ok(reply.get("data").cloned().unwrap_or(Value::Null))
    }

    /// Create a session in `directory` under the runner's chosen `id`, so a retried
    /// create after a lost reply names the same session.
    pub async fn create_session(
        &self,
        id: &str,
        directory: &str,
        model: Option<Value>,
    ) -> Result<Value, ClientError> {
        let mut body = json!({"id": id, "location": {"directory": directory}});
        if let Some(model) = model {
            body["model"] = model;
        }
        self.data("POST", "/api/session", Some(body)).await
    }

    /// Create an empty fork session `id` in the head's `directory`, under `model`.
    /// It is a root session: on OpenCode 2.3.0 a session with `parentID` reports its
    /// answer into its parent and wakes it. Nothing of the head's history is copied.
    pub async fn create_child_session(
        &self,
        id: &str,
        directory: &str,
        model: Value,
    ) -> Result<Value, ClientError> {
        let body = json!({
            "id": id,
            "location": {"directory": directory},
            "model": model,
        });
        self.data("POST", "/api/session", Some(body)).await
    }

    /// Copy the session's whole settled history through OpenCode's native fork.
    pub async fn fork(&self, session: &str) -> Result<Value, ClientError> {
        self.data(
            "POST",
            &format!("/api/session/{}/fork", segment(session)),
            Some(json!({})),
        )
        .await
    }

    /// The session, or `None` when the server holds no session with that id.
    pub async fn session(&self, id: &str) -> Result<Option<Value>, ClientError> {
        Ok(self
            .http
            .json(
                "GET",
                &format!("/api/session/{}", segment(id)),
                None,
                BUDGET,
            )
            .await?
            .map(|reply| reply["data"].clone()))
    }

    /// Admit one input. `body` carries the message `id` the runner chose, the prompt's
    /// `text` and `files`, `metadata`, `delivery` (`steer` or `queue`) and `resume`.
    pub async fn prompt(&self, session: &str, body: Value) -> Result<Value, ClientError> {
        self.prompt_in(&self.place().await, session, body).await
    }

    /// [`Self::prompt`] for a caller that holds a [`Place`].
    pub async fn prompt_in(
        &self,
        place: &Place,
        session: &str,
        body: Value,
    ) -> Result<Value, ClientError> {
        let path = format!("/api/session/{}/prompt", segment(session));
        self.http
            .json_in(place, "POST", &path, Some(body), BUDGET)
            .await?
            .ok_or(ClientError::Gone)
            .map(|reply| reply["data"].clone())
    }

    /// Ask the session for a compaction, written as message `id` once the session is
    /// idle. A plugin's `compaction` hook supplies its text, so no model call is made.
    pub async fn compact(&self, session: &str, id: &str) -> Result<Value, ClientError> {
        self.data(
            "POST",
            &format!("/api/session/{}/compact", segment(session)),
            Some(json!({"id": id, "delivery": "queue"})),
        )
        .await
    }

    /// Switch the model the session's next provider turns use (`session.switchModel`).
    /// `model` is `{providerID, id, variant?}`. The server stores the switch as a
    /// `model-switched` message, and stores nothing when the model is already in use.
    pub async fn switch_model(&self, session: &str, model: Value) -> Result<(), ClientError> {
        self.switch_model_in(&self.place().await, session, model)
            .await
    }

    /// [`Self::switch_model`] for a caller that holds a [`Place`].
    pub async fn switch_model_in(
        &self,
        place: &Place,
        session: &str,
        model: Value,
    ) -> Result<(), ClientError> {
        self.http
            .json_in(
                place,
                "POST",
                &format!("/api/session/{}/model", segment(session)),
                Some(json!({"model": model})),
                BUDGET,
            )
            .await?
            .ok_or(ClientError::Gone)
            .map(drop)
    }

    /// Switch the agent the session's next provider turns run under
    /// (`session.switchAgent`), stored as an `agent-switched` message.
    pub async fn switch_agent(&self, session: &str, agent: &str) -> Result<(), ClientError> {
        self.http
            .json(
                "POST",
                &format!("/api/session/{}/agent", segment(session)),
                Some(json!({"agent": agent})),
                BUDGET,
            )
            .await?
            .ok_or(ClientError::Gone)
            .map(drop)
    }

    /// Move the session to `directory`, which must exist. The server applies the move to an
    /// idle session before it answers, also when the session's old directory is gone, and
    /// stores one `location-switched` message, also when the session is in `directory`
    /// already. It opens the project there first, which can take longer than other calls.
    pub async fn move_session(&self, session: &str, directory: &str) -> Result<(), ClientError> {
        self.http
            .json(
                "POST",
                &format!("/api/session/{}/move", segment(session)),
                Some(json!({"directory": directory})),
                crate::http::Mutation::Other.budget(),
            )
            .await?
            .ok_or(ClientError::Gone)
            .map(drop)
    }

    /// Stop the session's running execution. `false` when it was already idle.
    pub async fn interrupt(&self, session: &str) -> Result<bool, ClientError> {
        let reply = self
            .http
            .json(
                "POST",
                &format!("/api/session/{}/interrupt", segment(session)),
                Some(json!({})),
                BUDGET,
            )
            .await?
            .ok_or(ClientError::Gone)?;
        reply["interrupted"]
            .as_bool()
            .ok_or(ClientError::InvalidResponse)
    }

    /// Settle one durable interrupt through a holder without sending it twice after
    /// a lost reply. The key must be reused for every retry of that same Stop only.
    pub async fn interrupt_keyed(&self, session: &str, key: &str) -> Result<bool, ClientError> {
        let reply = self
            .http
            .json_keyed(
                "POST",
                &format!("/api/session/{}/interrupt", segment(session)),
                Some(json!({})),
                BUDGET,
                key,
            )
            .await?
            .ok_or(ClientError::Gone)?;
        reply["interrupted"]
            .as_bool()
            .ok_or(ClientError::InvalidResponse)
    }

    /// Whether the session is executing now: the server lists only active sessions.
    pub async fn active(&self, session: &str) -> Result<bool, ClientError> {
        Ok(self.all_active().await?.contains_key(session))
    }

    /// Whether any session is executing now.
    pub async fn any_active(&self) -> Result<bool, ClientError> {
        Ok(!self.all_active().await?.is_empty())
    }

    async fn all_active(&self) -> Result<serde_json::Map<String, Value>, ClientError> {
        let reply = self
            .http
            .json("GET", "/api/session/active", None, BUDGET)
            .await?
            .ok_or(ClientError::InvalidResponse)?;
        match reply {
            Value::Object(mut reply) => match reply.remove("data") {
                Some(Value::Object(active)) => Ok(active),
                _ => Err(ClientError::InvalidResponse),
            },
            _ => Err(ClientError::InvalidResponse),
        }
    }

    /// The answer at `path` (a `GET` answering JSON of at most 1 MiB) exactly as the server
    /// sent it.
    pub async fn get_bytes(&self, path: &str) -> Result<bytes::Bytes, ClientError> {
        self.http
            .raw_json(path, BUDGET, 1 << 20)
            .await?
            .ok_or(ClientError::Gone)
    }

    /// Remove the session and its history. `true` when it is gone.
    pub async fn remove(&self, session: &str) -> Result<(), ClientError> {
        self.http
            .json(
                "DELETE",
                &format!("/api/session/{}", segment(session)),
                None,
                BUDGET,
            )
            .await
            .map(|_| ())
    }

    /// One stored message as the server decodes it, or `None` when it holds none by that id.
    pub async fn message(&self, session: &str, mid: &str) -> Result<Option<Value>, ClientError> {
        Ok(self
            .http
            .json_capped(
                &format!("/api/session/{}/message/{}", segment(session), segment(mid)),
                BUDGET,
                MESSAGE_BYTES,
            )
            .await?
            .map(|reply| reply["data"].clone()))
    }

    /// A bounded existence check; the caller only needs to know whether the anchor
    /// still exists and how much of its read budget the response consumed.
    pub async fn message_presence(
        &self,
        session: &str,
        mid: &str,
        bytes: usize,
    ) -> Result<Option<usize>, ClientError> {
        let path = format!("/api/session/{}/message/{}", segment(session), segment(mid));
        Ok(self
            .http
            .raw_json(&path, BUDGET, bytes.min(MESSAGE_BYTES))
            .await?
            .map(|body| body.len()))
    }

    /// One stored message's JSON text exactly as the server wrote it (the reply's `data`),
    /// or `None` when it holds none by that id. Decoding into a `Value` would sort every
    /// object's keys, so a caller that passes the message on byte for byte reads it here.
    pub async fn message_text(
        &self,
        session: &str,
        mid: &str,
    ) -> Result<Option<String>, ClientError> {
        #[derive(serde::Deserialize)]
        struct Reply<'a> {
            #[serde(borrow)]
            data: &'a serde_json::value::RawValue,
        }
        let path = format!("/api/session/{}/message/{}", segment(session), segment(mid));
        let Some(bytes) = self.http.raw_json(&path, BUDGET, MESSAGE_BYTES).await? else {
            return Ok(None);
        };
        let reply: Reply<'_> =
            serde_json::from_slice(&bytes).map_err(|_| ClientError::InvalidResponse)?;
        Ok(Some(reply.data.get().to_owned()))
    }

    /// One page of the session's messages as the server decodes them, in `order` (`asc`
    /// or `desc`) or continuing from `cursor`, with the cursors for the next page.
    pub async fn messages(
        &self,
        session: &str,
        order: &str,
        cursor: Option<&str>,
        limit: u32,
    ) -> Result<(Vec<Value>, Value), ClientError> {
        let (rows, cursor, _) = self
            .messages_bounded(session, order, cursor, limit, MESSAGE_BYTES)
            .await?;
        Ok((rows, cursor))
    }

    /// A page constrained by the caller's remaining byte budget, with its decoded
    /// body length. Smaller-page retries use the same ceiling.
    pub async fn messages_bounded(
        &self,
        session: &str,
        order: &str,
        cursor: Option<&str>,
        limit: u32,
        bytes: usize,
    ) -> Result<(Vec<Value>, Value, usize), ClientError> {
        self.message_page(session, order, cursor, limit, bytes)
            .await
    }

    /// A bounded page with each record's JSON untouched, including tool-input key order.
    pub async fn messages_text(
        &self,
        session: &str,
        cursor: Option<&str>,
        limit: u32,
    ) -> Result<(Vec<Box<serde_json::value::RawValue>>, Value), ClientError> {
        let (data, cursor, _) = self
            .message_page(session, "asc", cursor, limit, MESSAGE_BYTES)
            .await?;
        Ok((data, cursor))
    }

    async fn message_page<T: serde::de::DeserializeOwned>(
        &self,
        session: &str,
        order: &str,
        cursor: Option<&str>,
        limit: u32,
        bytes: usize,
    ) -> Result<(Vec<T>, Value, usize), ClientError> {
        #[derive(serde::Deserialize)]
        struct Page<T> {
            data: Vec<T>,
            #[serde(default)]
            cursor: Value,
        }
        // A page of large messages (long tool outputs) can outgrow what one reply takes:
        // the same page is asked again for fewer messages, down to one, and the cursors
        // carry on from wherever the shorter page ends. Callers follow `next`, never the
        // page's length.
        let mut limit = limit.max(1);
        loop {
            let mut path = format!("/api/session/{}/message?limit={limit}", segment(session));
            match cursor {
                Some(cursor) => path.push_str(&format!("&cursor={}", segment(cursor))),
                None => path.push_str(&format!("&order={order}")),
            }
            let cap = if limit == 1 {
                MESSAGE_BYTES
            } else {
                PAGE_BYTES
            };
            let reply = match self.http.raw_json(&path, BUDGET, cap.min(bytes)).await {
                Err(ClientError::TooLarge) if limit > 1 => {
                    limit = (limit / 4).max(1);
                    continue;
                }
                reply => reply?.ok_or(ClientError::Gone)?,
            };
            let Page { data, cursor } =
                serde_json::from_slice(&reply).map_err(|_| ClientError::InvalidResponse)?;
            return Ok((data, cursor, reply.len()));
        }
    }

    /// The chat models the server offers sessions in `directory`, as it describes them
    /// (`Model.Info`: `providerID`, `id`, `modelID`, `limit` and the rest).
    pub async fn models(&self, directory: &str) -> Result<Vec<Value>, ClientError> {
        let path = format!("/api/model?location[directory]={}", segment(directory));
        let reply = self
            .http
            .json("GET", &path, None, BUDGET)
            .await?
            .ok_or(ClientError::Gone)?;
        reply["data"]
            .as_array()
            .cloned()
            .ok_or(ClientError::InvalidResponse)
    }

    /// Plugin readiness is local to a folder, not established by the default location.
    pub async fn plugins(&self, directory: &str) -> Result<Value, ClientError> {
        let path = format!("/api/plugin?location[directory]={}", segment(directory));
        self.http
            .json("GET", &path, None, BUDGET)
            .await?
            .ok_or(ClientError::Gone)
    }

    /// Call any other route, as a person's own client would: the answer's `data`, `Null`
    /// for a route that answers with no content, or `None` when the server answers 404.
    pub async fn request(
        &self,
        method: &str,
        path: &str,
        body: Option<Value>,
    ) -> Result<Option<Value>, ClientError> {
        Ok(self
            .http
            .json(method, path, body, BUDGET)
            .await?
            .map(|reply| reply.get("data").cloned().unwrap_or(Value::Null)))
    }

    async fn data(
        &self,
        method: &str,
        path: &str,
        body: Option<Value>,
    ) -> Result<Value, ClientError> {
        let reply = self
            .http
            .json(method, path, body, BUDGET)
            .await?
            .ok_or(ClientError::Gone)?;
        Ok(reply["data"].clone())
    }
}

/// What [`Client::session_log`] read of a session's durable event log.
#[derive(Debug)]
pub struct SessionLog {
    /// The session's durable events after the sequence asked for, oldest first, each as
    /// the server sends it: `{id, created, type, durable: {aggregateID, seq, version},
    /// data}`.
    pub events: Vec<Value>,
    /// The sequence the server's log holds every one of the session's events through,
    /// from the log's closing `log.synced` marker; `None` when the session has no durable
    /// event at all.
    pub synced: Option<u64>,
}

#[cfg(test)]
mod tests;

impl Client {
    /// The session's complete export, `GET /api/experimental/session/:id/export`, as
    /// OpenCode 2.2.3 serves it: `{data: {info, messages}}`, the session's own record and
    /// every message it projects, oldest first. The answer is the `data` member's bytes
    /// exactly as the server wrote them, so a reader that checks a digest of the file it
    /// is given checks OpenCode's own text; decoding into a `Value` would sort every
    /// object's keys. `None` when the server holds no such session. The whole history
    /// comes in one reply, so this reads longer and larger replies than any other route.
    pub async fn session_export(&self, session: &str) -> Result<Option<bytes::Bytes>, ClientError> {
        /// A head holding months of messages and their photos exports in one reply.
        const EXPORT_BUDGET: Duration = Duration::from_secs(300);
        const EXPORT_BYTES: usize = 2 * 1024 * 1024 * 1024;
        #[derive(serde::Deserialize)]
        struct Reply<'a> {
            #[serde(borrow)]
            data: &'a serde_json::value::RawValue,
        }
        let path = format!("/api/experimental/session/{}/export", segment(session));
        let Some(body) = self
            .http
            .raw_json(&path, EXPORT_BUDGET, EXPORT_BYTES)
            .await?
        else {
            return Ok(None);
        };
        let reply: Reply<'_> =
            serde_json::from_slice(&body).map_err(|_| ClientError::InvalidResponse)?;
        Ok(Some(body.slice_ref(reply.data.get().as_bytes())))
    }

    /// The durable events of `session` after its sequence `after`, read from the server's
    /// session log, `GET /api/experimental/session/:id/log?after=<seq>&follow=false`.
    /// OpenCode marks the route experimental; this reads it as OpenCode 2.2.3 (the version
    /// the module pins) serves it: server-sent events, one `data:` line per event with a
    /// sequence above `after`, then one `log.synced` marker naming the sequence the log
    /// was read through. A read that doesn't reach the marker within the budget, or whose
    /// events outgrow a page of messages, fails, so a caller never takes a partial log
    /// for the whole of it.
    pub async fn session_log(&self, session: &str, after: u64) -> Result<SessionLog, ClientError> {
        use http_body_util::BodyExt;
        let path = format!(
            "/api/experimental/session/{}/log?after={after}&follow=false",
            segment(session)
        );
        tokio::time::timeout(BUDGET, async {
            let mut body = self.http.stream_at(&path, BUDGET).await?;
            let mut events = Vec::new();
            let mut pending: Vec<u8> = Vec::new();
            // How much of `pending` holds no line end, and how much was read in all.
            let mut searched = 0;
            let mut read = 0;
            loop {
                let frame = match body.frame().await {
                    Some(Ok(frame)) => frame,
                    Some(Err(_)) => return Err(ClientError::Transport),
                    None => return Err(ClientError::InvalidResponse),
                };
                let Some(bytes) = frame.data_ref() else {
                    continue;
                };
                read += bytes.len();
                if read > PAGE_BYTES {
                    return Err(ClientError::TooLarge);
                }
                pending.extend_from_slice(bytes);
                let mut start = 0;
                while let Some(end) = pending[searched..].iter().position(|byte| *byte == b'\n') {
                    let line = &pending[start..searched + end];
                    start = searched + end + 1;
                    searched = start;
                    let Some(data) = line.strip_prefix(b"data:") else {
                        continue;
                    };
                    let item: Value =
                        serde_json::from_slice(data).map_err(|_| ClientError::InvalidResponse)?;
                    if item["type"] == "log.synced" {
                        return Ok(SessionLog {
                            events,
                            synced: item["seq"].as_u64(),
                        });
                    }
                    events.push(item);
                }
                pending.drain(..start);
                searched = pending.len();
            }
        })
        .await
        .map_err(|_| ClientError::Transport)?
    }
}

#[cfg(test)]
mod scenario_tests {
    use super::*;

    #[tokio::test]
    async fn scenario_fork_posts_an_empty_body_to_the_encoded_native_session() {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut request = Vec::new();
            loop {
                let mut bytes = [0; 1024];
                let count = stream.read(&mut bytes).unwrap();
                assert_ne!(count, 0);
                request.extend_from_slice(&bytes[..count]);
                if request
                    .windows(4)
                    .position(|window| window == b"\r\n\r\n")
                    .is_some_and(|end| request.len() >= end + 6)
                {
                    break;
                }
            }
            let body = r#"{"data":{"id":"ses_new"}}"#;
            write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
            String::from_utf8(request).unwrap()
        });
        let client = Client::new(ServerEndpoint {
            base_url: format!("http://{address}"),
            password: "scenario-secret".into(),
        })
        .unwrap();
        assert_eq!(
            client.fork("ses_source/with space").await.unwrap(),
            json!({"id":"ses_new"})
        );
        let request = server.join().unwrap();
        assert!(
            request.starts_with("POST /api/session/ses_source%2Fwith%20space/fork HTTP/1.1\r\n"),
            "{request}"
        );
        assert_eq!(request.split_once("\r\n\r\n").unwrap().1, "{}");
        assert!(request
            .to_ascii_lowercase()
            .contains("authorization: basic "));
    }
}
