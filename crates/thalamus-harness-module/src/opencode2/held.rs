//! The shared OpenCode 2 server under its holder (`crate::holder`): launched through a new
//! holder, or adopted from the holder an earlier module instance launched, and reached only
//! through it.
//!
//! The module never learns the server's address or password. It attaches to the holder at
//! its generation and gets the holder's host-call listener with a token for that generation;
//! every call to the server goes there ([`Held::client`]). The attachment carries the rest:
//! the server's events, which the holder follows and the driver takes in
//! ([`HeldEvent`]); the plugin's requests, which the holder proxies from its own listener
//! and the module answers through its plugin endpoint; the fenced `stop`; and the `exit`
//! notice when the server ends.

use crate::holder::{
    client::{self as holders, AttachmentWriter, ClientError, Credentials},
    protocol::{ExitNotice, FromHolder},
    record::HolderRecord,
};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use thalamus_harness_opencode::{http::HolderEndpoint, v2::Client};

/// The holder's host id for the shared OpenCode 2 server.
pub(crate) const HOST_ID: &str = "opencode2";

/// What the driver takes from the server's event stream, which the holder follows.
#[derive(Debug)]
pub(crate) enum HeldEvent {
    /// One event's `data`.
    Event(String),
    /// The driver must read every session's state in full: it is attaching afresh, the
    /// events it needs are no longer in the holder's buffer, or the holder's own stream
    /// had a break.
    CatchUp,
}

/// Why a held server's attachment ended.
#[derive(Clone, Debug)]
pub(crate) enum End {
    /// The holder reported the server's end.
    Exit(ExitNotice),
    /// The connection to the holder ended with no such report: the holder died, stopped
    /// answering, or a newer instance displaced this one. The server is not known to have
    /// ended.
    Lost(String),
}

/// How the attached server's plugin requests are answered: by path and JSON body, with the
/// status and the JSON answer.
pub(crate) type PluginAnswerer = Arc<
    dyn Fn(
            String,
            Value,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = (u16, Value)> + Send>>
        + Send
        + Sync,
>;

#[derive(Default)]
struct Replies {
    /// Requests waiting for their answer, by id.
    waiting: HashMap<u64, tokio::sync::oneshot::Sender<Result<Value, ClientError>>>,
    /// Answers that arrived before their request was registered.
    arrived: HashMap<u64, Result<Value, ClientError>>,
}

/// An attachment to the shared server's holder, read by a task of its own.
pub(crate) struct Held {
    /// The holder's record as it attached.
    pub record: HolderRecord,
    /// The server's client, through the holder's host-call listener.
    pub client: Arc<Client>,
    pub endpoint: HolderEndpoint,
    writer: Arc<tokio::sync::Mutex<AttachmentWriter>>,
    replies: Arc<Mutex<Replies>>,
    ended: tokio::sync::watch::Receiver<Option<End>>,
    reader: tokio::task::JoinHandle<()>,
}

impl Drop for Held {
    fn drop(&mut self) {
        // The connection closes with the reader: the holder detaches this instance and
        // keeps its server, answering the plugin `503 recovering` until another attaches.
        self.reader.abort();
    }
}

impl Held {
    /// Attach to the holder `record` names (its secret is in `dir`) as this module
    /// instance at `generation`, waiting at most `wait` ([`crate::holder::hello_wait`]).
    /// Events go to `events`, and plugin requests are answered by `plugin`.
    pub(crate) async fn attach(
        dir: &Path,
        record: &HolderRecord,
        generation: u64,
        wait: std::time::Duration,
        events: tokio::sync::mpsc::UnboundedSender<HeldEvent>,
        plugin: Option<PluginAnswerer>,
    ) -> Result<Self, String> {
        let credentials = Credentials::of(dir, record)
            .map_err(|error| format!("the holder's secret can't be read: {error}"))?;
        let attachment = tokio::time::timeout(
            wait,
            holders::hello(&credentials, crate::holder::instance(), generation),
        )
        .await
        .map_err(|_| {
            format!(
                "holder {} didn't answer within {wait:?}",
                record.holder.identity.pid
            )
        })?
        .map_err(|error| format!("holder {}: {error}", record.holder.identity.pid))?;
        let grant = attachment
            .proxy
            .clone()
            .ok_or("the holder gives no host calls")?;
        let endpoint = HolderEndpoint {
            base_url: grant.endpoint,
            token: grant.token,
            generation: Some(attachment.generation),
        };
        let client =
            Arc::new(Client::through_holder(endpoint.clone()).map_err(|error| error.to_string())?);
        let record = attachment.record.clone();
        let (reader, mut writer) = attachment.split();
        // Every event from a full catch-up on: a new attachment knows nothing yet.
        writer
            .subscribe(None)
            .await
            .map_err(|error| format!("subscribing to the server's events: {error}"))?;
        let writer = Arc::new(tokio::sync::Mutex::new(writer));
        let replies = Arc::new(Mutex::new(Replies::default()));
        let (ended_sender, ended) = tokio::sync::watch::channel(None);
        let reader = tokio::spawn(read(
            reader,
            writer.clone(),
            replies.clone(),
            ended_sender,
            events,
            plugin,
        ));
        Ok(Self {
            record,
            client,
            endpoint,
            writer,
            replies,
            ended,
            reader,
        })
    }

    /// Why the attachment ended, once it has.
    pub(crate) fn ended(&self) -> Option<End> {
        self.ended.borrow().clone()
    }

    /// Until the attachment ends, at most `within`: why it ended.
    pub(crate) async fn end(&self, within: std::time::Duration) -> Option<End> {
        let mut ended = self.ended.clone();
        let found = tokio::time::timeout(within, ended.wait_for(Option::is_some))
            .await
            .ok()?
            .ok()?
            .clone();
        found
    }

    /// Ask the holder to stop the server, fenced at this attachment's generation: the
    /// keeper stops it by its pid with its ladder, and the holder's `exit` notice follows.
    pub(crate) async fn stop(&self, reason: &str) -> Result<(), String> {
        let id = self
            .writer
            .lock()
            .await
            .stop(reason)
            .await
            .map_err(|error| error.to_string())?;
        let (sender, answer) = tokio::sync::oneshot::channel();
        {
            let mut replies = self.replies.lock().unwrap_or_else(|p| p.into_inner());
            match replies.arrived.remove(&id) {
                Some(arrived) => {
                    let _ = sender.send(arrived);
                }
                None => {
                    replies.waiting.insert(id, sender);
                }
            }
        }
        match tokio::time::timeout(std::time::Duration::from_secs(10), answer).await {
            Ok(Ok(Ok(_))) => Ok(()),
            Ok(Ok(Err(error))) => Err(error.to_string()),
            Ok(Err(_)) => Err("the holder's connection ended".into()),
            Err(_) => Err("the holder didn't answer the stop".into()),
        }
    }
}

/// Read the holder's messages until the connection ends.
async fn read(
    mut reader: holders::AttachmentReader,
    writer: Arc<tokio::sync::Mutex<AttachmentWriter>>,
    replies: Arc<Mutex<Replies>>,
    ended: tokio::sync::watch::Sender<Option<End>>,
    events: tokio::sync::mpsc::UnboundedSender<HeldEvent>,
    plugin: Option<PluginAnswerer>,
) {
    let lost = |why: String| {
        ended.send_if_modified(|end| {
            if end.is_none() {
                *end = Some(End::Lost(why));
                true
            } else {
                false
            }
        });
    };
    let reply = |id: u64, answer: Result<Value, ClientError>| {
        let mut replies = replies.lock().unwrap_or_else(|p| p.into_inner());
        match replies.waiting.remove(&id) {
            Some(waiting) => {
                let _ = waiting.send(answer);
            }
            None => {
                replies.arrived.insert(id, answer);
            }
        }
    };
    loop {
        match reader.next().await {
            Ok(Some(FromHolder::Event { data, .. })) => {
                let _ = events.send(HeldEvent::Event(data));
            }
            Ok(Some(FromHolder::CatchUp { .. })) => {
                let _ = events.send(HeldEvent::CatchUp);
            }
            Ok(Some(FromHolder::PluginRequest {
                id,
                method,
                path,
                body,
                ..
            })) => {
                let (writer, plugin) = (writer.clone(), plugin.clone());
                tokio::spawn(async move {
                    let (status, answer) = answer_plugin(plugin, &method, &path, &body).await;
                    let _ = writer
                        .lock()
                        .await
                        .plugin_response(id, status, answer.to_string().as_bytes())
                        .await;
                });
            }
            Ok(Some(FromHolder::Reply { id, result })) => reply(id, Ok(result)),
            Ok(Some(FromHolder::Refused {
                id: Some(id),
                code,
                message,
            })) => reply(id, Err(ClientError::Refused { code, message })),
            Ok(Some(FromHolder::Exit(notice))) => {
                tracing::warn!(target: "opencode2", reason = notice.reason.as_str(), status = ?notice.status,
                    "the held OpenCode 2 server ended");
                ended.send_replace(Some(End::Exit(notice)));
            }
            Ok(Some(FromHolder::Revoked { generation })) => {
                lost(format!("displaced by generation {generation}"));
                return;
            }
            Ok(Some(_)) => {}
            Ok(None) => {
                lost("the holder closed the connection".into());
                return;
            }
            Err(error) => {
                lost(error.to_string());
                return;
            }
        }
    }
}

/// The answer to one plugin request: a `POST` whose body is JSON, answered by the plugin
/// endpoint, or `503 recovering` while this module has none.
async fn answer_plugin(
    plugin: Option<PluginAnswerer>,
    method: &str,
    path: &str,
    body: &str,
) -> (u16, Value) {
    use base64::Engine;
    let Some(plugin) = plugin else {
        return (503, json!({"error": "recovering"}));
    };
    if method != "POST" {
        return (405, json!({"error": "method_not_allowed"}));
    }
    let Ok(bytes) = base64::engine::general_purpose::STANDARD.decode(body) else {
        return (400, json!({"error": "invalid_request"}));
    };
    let Ok(value) = serde_json::from_slice::<Value>(&bytes) else {
        return (400, json!({"error": "invalid_request"}));
    };
    let path = path.split('?').next().unwrap_or_default().to_owned();
    plugin(path, value).await
}
