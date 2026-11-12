//! A module instance's attachment to a holder (`crate::holder`), read by a task of its own:
//! the host's events, the plugin's requests, which the instance answers, the answers to the
//! instance's own requests (a fenced `stop`, a `mutate`), and the `exit` notice when the host
//! ends. Each held host kind builds on it: the shared OpenCode 2 server
//! (`crate::opencode2::held`) and each hosted Pi head (`crate::pi_hosted`).

use super::{
    client::{self as holders, AttachmentWriter, ClientError, Credentials, Mutation},
    protocol::{ExitNotice, FromHolder, OpRecord},
    proxy::ProxyGrant,
    record::HolderRecord,
};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};

/// What the host's subscriber takes from the holder's buffer of the host's events.
#[derive(Debug)]
pub(crate) enum HeldEvent {
    /// One event's `data`.
    Event(String),
    /// The subscriber must read the host's state in full: it is attaching afresh, the
    /// events it needs are no longer in the holder's buffer, or the holder's own stream
    /// had a break.
    CatchUp,
}

/// Why an attachment ended.
#[derive(Clone, Debug)]
pub(crate) enum End {
    /// The holder reported the host's end.
    Exit(ExitNotice),
    /// The connection to the holder ended with no such report: the holder died, stopped
    /// answering, or a newer instance displaced this one. The host is not known to have
    /// ended.
    Lost(String),
}

/// How the host's plugin requests are answered: by path and JSON body, with the status and
/// the JSON answer.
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

/// An attachment to a holder at one generation.
pub(crate) struct Attached {
    /// The holder's record as it attached.
    pub record: HolderRecord,
    pub generation: u64,
    /// The holder's host-call listener and this generation's token, for a host with a
    /// control listener of its own.
    pub proxy: Option<ProxyGrant>,
    /// The op records not yet done that the holder handed over at this attach: ops earlier
    /// instances sent, whose outcome this one may have to read from the host and resolve.
    pub handed_ops: Vec<OpRecord>,
    writer: Arc<tokio::sync::Mutex<AttachmentWriter>>,
    replies: Arc<Mutex<Replies>>,
    ended: tokio::sync::watch::Receiver<Option<End>>,
    reader: tokio::task::JoinHandle<()>,
}

impl Drop for Attached {
    fn drop(&mut self) {
        // The connection closes with the reader: the holder detaches this instance and
        // keeps its host, answering the plugin `503 recovering` until another attaches.
        self.reader.abort();
    }
}

impl Attached {
    /// Attach to the holder `record` names (its secret is in `dir`) as this module
    /// instance at `generation`, waiting at most `wait` ([`crate::holder::hello_wait`]), and
    /// subscribe to the host's events from a full catch-up. Events go to `events`, and
    /// plugin requests are answered by `plugin`. The holder's record as it stands at the
    /// `hello` must pass `compat`: a holder this build can't serve is left unattached, with
    /// its `highest_generation` as it was.
    pub(crate) async fn attach(
        dir: &Path,
        record: &HolderRecord,
        generation: u64,
        wait: std::time::Duration,
        events: tokio::sync::mpsc::UnboundedSender<HeldEvent>,
        plugin: Option<PluginAnswerer>,
        compat: &super::compat::Compat,
    ) -> Result<Self, String> {
        Self::attach_for(dir, record, generation, wait, events, plugin, compat, false).await
    }

    /// [`Self::attach`] to a host this build is to replace
    /// ([`super::client::to_replace`]), only to stop it: its events are dropped, and its
    /// plugin's requests are answered `503 recovering`.
    pub(crate) async fn attach_to_replace(
        dir: &Path,
        record: &HolderRecord,
        generation: u64,
        wait: std::time::Duration,
        compat: &super::compat::Compat,
    ) -> Result<Self, String> {
        let (events, _dropped) = tokio::sync::mpsc::unbounded_channel();
        Self::attach_for(dir, record, generation, wait, events, None, compat, true).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn attach_for(
        dir: &Path,
        record: &HolderRecord,
        generation: u64,
        wait: std::time::Duration,
        events: tokio::sync::mpsc::UnboundedSender<HeldEvent>,
        plugin: Option<PluginAnswerer>,
        compat: &super::compat::Compat,
        to_replace: bool,
    ) -> Result<Self, String> {
        let credentials = Credentials::of(dir, record)
            .map_err(|error| format!("the holder's secret can't be read: {error}"))?;
        // The start's preflight already waited the hello bound on this holder, which didn't
        // answer: it is Unknown now, and the re-ask sends a real `hello`.
        if compat.silent.take(record) {
            return Err(format!(
                "holder {} didn't answer the start's compatibility check within {wait:?}",
                record.holder.identity.pid
            ));
        }
        let hello = async {
            if to_replace {
                holders::hello_to_replace(&credentials, super::instance(), generation, compat).await
            } else {
                holders::hello_checked(&credentials, super::instance(), generation, compat).await
            }
        };
        let attachment = tokio::time::timeout(wait, hello)
            .await
            .map_err(|_| {
                format!(
                    "holder {} didn't answer within {wait:?}",
                    record.holder.identity.pid
                )
            })?
            .map_err(|error| format!("holder {}: {error}", record.holder.identity.pid))?;
        let proxy = attachment.proxy.clone();
        let generation = attachment.generation;
        let record = attachment.record.clone();
        let handed_ops = attachment.ops.clone();
        let (reader, mut writer) = attachment.split();
        // Every event from a full catch-up on: a new attachment knows nothing yet.
        writer
            .subscribe(None)
            .await
            .map_err(|error| format!("subscribing to the host's events: {error}"))?;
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
            generation,
            proxy,
            handed_ops,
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

    /// Why the attachment ended, once it has, however long that takes.
    pub(crate) async fn wait_end(&self) -> End {
        let mut ended = self.ended.clone();
        let found = ended
            .wait_for(Option::is_some)
            .await
            .ok()
            .and_then(|end| end.clone());
        found.unwrap_or_else(|| End::Lost("the attachment's reader ended".into()))
    }

    /// The answer to request `id`, at most `within` from now.
    async fn answer(&self, id: u64, within: std::time::Duration) -> Result<Value, String> {
        match self.answer_or_refusal(id, within).await? {
            Ok(answer) => Ok(answer),
            Err(error) => Err(error.to_string()),
        }
    }

    /// [`Self::answer`], with a refusal kept apart from a failure to get any answer.
    async fn answer_or_refusal(
        &self,
        id: u64,
        within: std::time::Duration,
    ) -> Result<Result<Value, ClientError>, String> {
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
        match tokio::time::timeout(within, answer).await {
            Ok(Ok(answer)) => Ok(answer),
            Ok(Err(_)) => Err("the holder's connection ended".into()),
            Err(_) => Err("the holder didn't answer in time".into()),
        }
    }

    /// Settle op `op_id`, whose outcome the holder couldn't confirm, with `outcome`, what
    /// this instance read of it from the host, at this attachment's generation: the op is
    /// done, and work the holder held back behind it may run. Answers the op's record as
    /// it stands after (an op not yet `unknown` is left as it was), or `None` when the
    /// holder holds no such op.
    pub(crate) async fn resolve(
        &self,
        op_id: &str,
        outcome: Value,
    ) -> Result<Option<OpRecord>, String> {
        let id = self
            .writer
            .lock()
            .await
            .resolve(op_id, outcome)
            .await
            .map_err(|error| error.to_string())?;
        match self
            .answer_or_refusal(id, std::time::Duration::from_secs(10))
            .await?
        {
            Ok(answer) => serde_json::from_value(answer)
                .map(Some)
                .map_err(|error| error.to_string()),
            Err(ClientError::Refused { code, .. }) if code == super::protocol::code::NO_SUCH_OP => {
                Ok(None)
            }
            Err(error) => Err(error.to_string()),
        }
    }

    /// Ask the holder to stop the host, fenced at this attachment's generation: the
    /// keeper stops it by its pid with its ladder, and the holder's `exit` notice follows.
    pub(crate) async fn stop(&self, reason: &str) -> Result<(), String> {
        let id = self
            .writer
            .lock()
            .await
            .stop(reason)
            .await
            .map_err(|error| error.to_string())?;
        self.answer(id, std::time::Duration::from_secs(10))
            .await
            .map(|_| ())
    }

    /// Send `mutation` at this attachment's generation, and its op record once it is done
    /// or `unknown`, at most `within` from now. A refusal keeps the holder's code, so the
    /// caller can tell work held back behind an `unknown` op from any other failure.
    pub(crate) async fn mutate(
        &self,
        mutation: Mutation,
        within: std::time::Duration,
    ) -> Result<OpRecord, MutateError> {
        let id = self
            .writer
            .lock()
            .await
            .mutate(mutation)
            .await
            .map_err(|error| MutateError::Failed(error.to_string()))?;
        match self
            .answer_or_refusal(id, within)
            .await
            .map_err(MutateError::Failed)?
        {
            Ok(answer) => serde_json::from_value(answer)
                .map_err(|error| MutateError::Failed(error.to_string())),
            Err(ClientError::Refused { code, message }) => {
                Err(MutateError::Refused { code, message })
            }
            Err(error) => Err(MutateError::Failed(error.to_string())),
        }
    }
}

/// Why [`Attached::mutate`] has no op record to answer.
#[derive(Debug)]
pub(crate) enum MutateError {
    /// The holder refused the mutation, with its code.
    Refused { code: String, message: String },
    /// The mutation or its answer was lost on the way.
    Failed(String),
}

impl std::fmt::Display for MutateError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Refused { code, message } => write!(f, "refused {code}: {message}"),
            Self::Failed(why) => f.write_str(why),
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
                tracing::warn!(target: "holder", reason = notice.reason.as_str(), status = ?notice.status,
                    "a held host ended");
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

/// The answer to one plugin request, answered by `plugin`, or `503 recovering` while this
/// module has none: a `POST` whose body is JSON, by its path, or a `GET` (a long poll whose
/// question is its query), by its path and query with a null body.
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
    if method == "GET" {
        return plugin(path.to_owned(), Value::Null).await;
    }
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
