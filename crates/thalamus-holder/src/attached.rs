//! A module instance's attachment to a holder, read by a task of its own:
//! the host's events, the plugin's requests, which the instance answers, the answers to the
//! instance's own requests (a fenced `stop`, a `mutate`), and the `exit` notice when the host
//! ends. Each held host kind builds on it: the shared OpenCode 2 server and each hosted Pi head.

use super::{
    client::{self as holders, AttachmentWriter, ClientError, Mutation},
    protocol::{ExitNotice, FromHolder, OpRecord},
    proxy::ProxyGrant,
    record::HolderRecord,
};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// Secrets and relay grants for the hosts a module attaches to. The holder client asks the
/// module to read control credentials, remove secrets for a gone holder, and restore or
/// revoke a host's relay access. For the attachment's exit notice, the module supplies a
/// callback that revokes the exact grant held when the attachment opened.
#[async_trait::async_trait]
pub trait AttachmentSecrets: Sync {
    async fn credentials(&self, record: &HolderRecord) -> Result<holders::Credentials, String>;
    async fn delete_holder(&self, host_id: &str) -> bool;
    async fn restore_relay(
        &self,
        record: &HolderRecord,
        secret: &str,
    ) -> Result<Option<bool>, String>;
    fn relay_revocation(&self, host_id: &str) -> Option<Box<dyn Fn() + Send>>;
    fn revoke_relay(&self, host_id: &str);
}

/// What the host's subscriber takes from the holder's buffer of the host's events.
#[derive(Clone, Debug)]
pub enum HeldEvent {
    /// One event's `data`.
    Event(String),
    /// Read the named session's state, or the host's state in full when no scope is
    /// known (a fresh attachment, evicted events, or a break in the holder's stream).
    CatchUp { session_id: Option<String> },
}

#[derive(Clone)]
pub enum EventSink {
    OpenCode(super::events::Sender<HeldEvent>),
    Lines(tokio::sync::mpsc::UnboundedSender<HeldEvent>),
    /// [`Self::Lines`] without the events whose data `unused` answers `true` for. They are
    /// dropped as they arrive: the queue has no limit, and a slow reader would let it fill
    /// with them.
    LinesExcept {
        sender: tokio::sync::mpsc::UnboundedSender<HeldEvent>,
        unused: fn(&str) -> bool,
    },
}

impl From<tokio::sync::mpsc::UnboundedSender<HeldEvent>> for EventSink {
    fn from(sender: tokio::sync::mpsc::UnboundedSender<HeldEvent>) -> Self {
        Self::Lines(sender)
    }
}

impl EventSink {
    pub fn send(&self, event: HeldEvent) {
        match self {
            Self::Lines(sender) => {
                let _ = sender.send(event);
            }
            Self::LinesExcept { sender, unused } => {
                if !matches!(&event, HeldEvent::Event(data) if unused(data)) {
                    let _ = sender.send(event);
                }
            }
            Self::OpenCode(sender) => {
                let bytes = match &event {
                    HeldEvent::Event(data) => data.capacity(),
                    HeldEvent::CatchUp { session_id } => {
                        session_id.as_ref().map_or(0, String::capacity)
                    }
                };
                sender.offer(event, bytes, || HeldEvent::CatchUp { session_id: None });
            }
        }
    }
}

/// Why an attachment ended.
#[derive(Clone, Debug)]
pub enum End {
    /// The holder reported the host's end.
    Exit(ExitNotice),
    /// The connection to the holder ended with no such report: the holder died, stopped
    /// answering, or a newer instance displaced this one. The host is not known to have
    /// ended.
    Lost(String),
}

/// How the host's plugin requests are answered: by path, headers and JSON body, with
/// the status and JSON answer. Loader reports travel in the headers, not the body.
pub type PluginAnswerer = Arc<
    dyn Fn(
            String,
            Vec<(String, String)>,
            Value,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = (u16, Value)> + Send>>
        + Send
        + Sync,
>;

#[derive(Default)]
struct Replies {
    /// The first stop request, timed locally; holder notices carry no timing fields.
    stop_requested: Option<std::time::Instant>,
    /// Requests waiting for their answer, by id.
    waiting: HashMap<u64, tokio::sync::oneshot::Sender<Result<Value, ClientError>>>,
    /// Answers that arrived before their request was registered.
    arrived: HashMap<u64, Result<Value, ClientError>>,
    /// The connection to the holder ended: no further answer comes.
    ended: bool,
}

impl Replies {
    /// Where the answer to request `id` arrives. The receiver fails once the connection has ended
    /// without that answer.
    fn register(&mut self, id: u64) -> tokio::sync::oneshot::Receiver<Result<Value, ClientError>> {
        let (sender, answer) = tokio::sync::oneshot::channel();
        if let Some(arrived) = self.arrived.remove(&id) {
            let _ = sender.send(arrived);
        } else if !self.ended {
            self.waiting.insert(id, sender);
        }
        answer
    }
}

/// An attachment to a holder at one generation.
pub struct Attached {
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
    #[cfg(feature = "test-support")]
    read_grant_for_test: tokio::sync::OnceCell<ProxyGrant>,
}

impl Drop for Attached {
    fn drop(&mut self) {
        // The connection closes with the reader: the holder detaches this instance and
        // keeps its host, answering the plugin `503 recovering` until another attaches.
        self.reader.abort();
    }
}

impl Attached {
    #[cfg(feature = "test-support")]
    pub async fn read_grant_for_test(&self) -> Result<ProxyGrant, String> {
        let grant = self
            .read_grant_for_test
            .get_or_try_init(|| async {
                let id = self
                    .writer
                    .lock()
                    .await
                    .read_grant_for_test()
                    .await
                    .map_err(|_| "the holder refused the private read-grant request")?;
                let reply = self.answer(id, super::hello_wait()).await?;
                serde_json::from_value(reply)
                    .map_err(|_| "the holder's private read-grant reply is invalid".to_owned())
            })
            .await?;
        Ok(grant.clone())
    }
    #[cfg(all(feature = "test-support", debug_assertions))]
    pub async fn refuse_prompts_for_test(&self) -> Result<(), String> {
        let id = self
            .writer
            .lock()
            .await
            .refuse_prompts_for_test()
            .await
            .map_err(|error| error.to_string())?;
        let reply = self
            .answer_or_refusal(id, std::time::Duration::from_secs(10))
            .await?
            .map_err(|error| error.to_string())?;
        if reply["refusing_prompts"] == true {
            Ok(())
        } else {
            Err(format!("unexpected prompt refusal seam answer: {reply}"))
        }
    }

    #[cfg(feature = "test-support")]
    #[cfg(unix)]
    pub async fn close_stdin_for_test(&self) {
        let id = self
            .writer
            .lock()
            .await
            .close_stdin_for_test()
            .await
            .unwrap();
        let answer = self
            .answer(id, std::time::Duration::from_secs(10))
            .await
            .unwrap();
        assert_eq!(answer["closed"], true);
    }
    /// Attach to the holder `record` names, reading its secret from Claustrum, as this module
    /// instance at `generation`, waiting at most `wait` ([`crate::hello_wait`]), and
    /// subscribe to the host's events from a full catch-up. Events go to `events`, and
    /// plugin requests are answered by `plugin`. The holder's record as it stands at the
    /// `hello` must pass `compat`: a holder this build can't serve is left unattached, with
    /// its `highest_generation` as it was.
    pub async fn attach(
        secrets: &dyn AttachmentSecrets,
        record: &HolderRecord,
        generation: u64,
        wait: std::time::Duration,
        events: impl Into<EventSink>,
        plugin: Option<PluginAnswerer>,
        compat: &dyn holders::AttachPolicy,
    ) -> Result<Self, String> {
        Self::attach_for(
            secrets,
            record,
            generation,
            wait,
            events.into(),
            plugin,
            compat,
            false,
        )
        .await
    }

    /// [`Self::attach`] to a host this build is to replace
    /// ([`super::client::to_replace`]), only to stop it: its events are dropped, and its
    /// plugin's requests are answered `503 recovering`.
    pub async fn attach_to_replace(
        secrets: &dyn AttachmentSecrets,
        record: &HolderRecord,
        generation: u64,
        wait: std::time::Duration,
        compat: &dyn holders::AttachPolicy,
    ) -> Result<Self, String> {
        let (events, _dropped) = tokio::sync::mpsc::unbounded_channel();
        Self::attach_for(
            secrets,
            record,
            generation,
            wait,
            events.into(),
            None,
            compat,
            true,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn attach_for(
        secrets: &dyn AttachmentSecrets,
        record: &HolderRecord,
        generation: u64,
        wait: std::time::Duration,
        events: EventSink,
        plugin: Option<PluginAnswerer>,
        compat: &dyn holders::AttachPolicy,
        to_replace: bool,
    ) -> Result<Self, String> {
        let credentials = secrets
            .credentials(record)
            .await
            .map_err(|error| format!("the holder's secret can't be read: {error}"))?;
        // The start's preflight already waited the hello bound on this holder, which didn't
        // answer: it is Unknown now, and the re-ask sends a real `hello`.
        if compat.take_silent(record) {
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
        if !to_replace {
            compat.check_relay_read(
                &record,
                secrets.restore_relay(&record, &credentials.secret).await,
            )?;
        }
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
            ReadContext {
                events,
                revoke_relay: secrets.relay_revocation(&record.host_id),
                execute_routes: compat.execute_routes(),
            },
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
            #[cfg(feature = "test-support")]
            read_grant_for_test: tokio::sync::OnceCell::new(),
        })
    }

    /// Why the attachment ended, once it has.
    pub fn ended(&self) -> Option<End> {
        self.ended.borrow().clone()
    }

    /// Until the attachment ends, at most `within`: why it ended.
    pub async fn end(&self, within: std::time::Duration) -> Option<End> {
        let mut ended = self.ended.clone();
        let found = tokio::time::timeout(within, ended.wait_for(Option::is_some))
            .await
            .ok()?
            .ok()?
            .clone();
        found
    }

    /// Why the attachment ended, once it has, however long that takes.
    #[cfg(any(unix, windows))]
    pub async fn wait_end(&self) -> End {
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
        let answer = self
            .replies
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .register(id);
        match tokio::time::timeout(within, answer).await {
            Ok(Ok(answer)) => Ok(answer),
            Ok(Err(_)) => Err("the holder's connection ended".into()),
            Err(_) => Err("the holder didn't answer in time".into()),
        }
    }

    /// Read an op's record only; never write to the host.
    pub async fn op(&self, op_id: &str) -> Result<Option<OpRecord>, String> {
        let id = self
            .writer
            .lock()
            .await
            .op(op_id)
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

    /// Settle op `op_id`, whose outcome the holder couldn't confirm, with `outcome`, what
    /// this instance read of it from the host, at this attachment's generation: the op is
    /// done, and work the holder held back behind it may run. Answers the op's record as
    /// it stands after (an op not yet `unknown` is left as it was), or `None` when the
    /// holder holds no such op.
    pub async fn resolve(&self, op_id: &str, outcome: Value) -> Result<Option<OpRecord>, String> {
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
    /// holder gives it its configured polite phase before the keeper's forced ladder,
    /// and the holder's `exit` notice follows.
    pub async fn stop(&self, reason: &str) -> Result<(), String> {
        let mut writer = self.writer.lock().await;
        self.replies
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .stop_requested
            .get_or_insert_with(std::time::Instant::now);
        let id = writer
            .stop(reason)
            .await
            .map_err(|error| error.to_string())?;
        drop(writer);
        self.answer(id, std::time::Duration::from_secs(10))
            .await
            .map(|_| ())
    }

    /// Send `mutation` at this attachment's generation, and its op record once it is done
    /// or `unknown`, at most `within` from now. A refusal keeps the holder's code, so the
    /// caller can tell work held back behind an `unknown` op from any other failure.
    pub async fn mutate(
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
pub enum MutateError {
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

struct ReadContext {
    events: EventSink,
    revoke_relay: Option<Box<dyn Fn() + Send>>,
    execute_routes: &'static [&'static str],
}

/// Read the holder's messages until the connection ends.
async fn read(
    mut reader: holders::AttachmentReader,
    writer: Arc<tokio::sync::Mutex<AttachmentWriter>>,
    replies: Arc<Mutex<Replies>>,
    ended: tokio::sync::watch::Sender<Option<End>>,
    ReadContext {
        events,
        revoke_relay,
        execute_routes,
    }: ReadContext,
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
        // Dropping their senders tells the requests that still wait.
        let mut replies = replies.lock().unwrap_or_else(|p| p.into_inner());
        replies.ended = true;
        replies.waiting.clear();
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
                events.send(HeldEvent::Event(data));
            }
            Ok(Some(FromHolder::CatchUp { session_id, .. })) => {
                events.send(HeldEvent::CatchUp { session_id });
            }
            Ok(Some(FromHolder::PluginRequest {
                id,
                method,
                path,
                body,
                resent,
                headers,
                ..
            })) => {
                let (writer, plugin) = (writer.clone(), plugin.clone());
                tokio::spawn(async move {
                    let (status, answer) = match resent
                        .then(|| resent_answer(execute_routes, &method, &path, &body))
                    {
                        Some(Some(answer)) => {
                            tracing::warn!(target: "holder", %path,
                                "a tool call with no call key was sent again after a lost link; it is answered as one that may have run, and isn't run again");
                            answer
                        }
                        _ => answer_plugin(plugin, &method, &path, headers, &body).await,
                    };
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
                if let Some(revoke) = &revoke_relay {
                    revoke();
                }
                let requested = replies
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .stop_requested;
                log_exit(&notice, requested);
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

/// The elapsed time ends at the notice, not at the keeper's later reap or holder exit.
#[cfg(unix)]
fn log_exit(notice: &ExitNotice, requested: Option<std::time::Instant>) {
    use std::os::unix::process::ExitStatusExt;
    let stop_ms = requested.map(|started| started.elapsed().as_millis());
    let signal = notice
        .status
        .and_then(|raw| std::process::ExitStatus::from_raw(raw).signal());
    if requested_normal_exit(notice, requested.is_some()) {
        tracing::info!(target: "holder", reason = notice.reason.as_str(), status = ?notice.status,
            ?stop_ms, "a held host ended after a requested stop");
    } else {
        let signal_name = signal.map(|signal| match signal {
            libc::SIGTERM => "SIGTERM",
            libc::SIGKILL => "SIGKILL",
            libc::SIGINT => "SIGINT",
            libc::SIGQUIT => "SIGQUIT",
            libc::SIGABRT => "SIGABRT",
            libc::SIGSEGV => "SIGSEGV",
            libc::SIGHUP => "SIGHUP",
            _ => "other signal",
        });
        tracing::warn!(target: "holder", reason = notice.reason.as_str(), status = ?notice.status,
            ?stop_ms, ?signal, ?signal_name, "a held host ended");
    }
}

#[cfg(unix)]
fn requested_normal_exit(notice: &ExitNotice, requested: bool) -> bool {
    requested
        && notice.reason == super::record::ExitReason::Stopped
        && notice.status.is_some_and(|raw| raw & 255 == 0)
}

#[cfg(windows)]
fn log_exit(notice: &ExitNotice, requested: Option<std::time::Instant>) {
    let stop_ms = requested.map(|started| started.elapsed().as_millis());
    if requested.is_some() && notice.reason == super::record::ExitReason::Stopped {
        tracing::info!(target: "holder", reason = notice.reason.as_str(), status = ?notice.status,
            ?stop_ms, "a held host ended after a requested stop");
    } else {
        tracing::warn!(target: "holder", reason = notice.reason.as_str(), status = ?notice.status,
            ?stop_ms, "a held host ended");
    }
}

#[cfg(all(test, unix))]
mod exit_log_tests {
    use super::*;
    use crate::record::ExitReason;

    type LogEvents = Vec<(tracing::Level, HashMap<String, String>)>;

    #[derive(Clone, Default)]
    struct Logs(Arc<Mutex<LogEvents>>);

    impl crate::test_tracing::Capture for Logs {
        fn event(&self, event: &tracing::Event<'_>) {
            struct Fields(HashMap<String, String>);
            impl tracing::field::Visit for Fields {
                fn record_debug(
                    &mut self,
                    field: &tracing::field::Field,
                    value: &dyn std::fmt::Debug,
                ) {
                    self.0.insert(field.name().into(), format!("{value:?}"));
                }
            }
            let mut fields = Fields(HashMap::new());
            event.record(&mut fields);
            self.0
                .lock()
                .unwrap()
                .push((*event.metadata().level(), fields.0));
        }
    }

    #[test]
    fn only_requested_normal_exits_are_info() {
        let logs = Logs::default();
        let _capture = crate::test_tracing::enter(logs.clone());
        let requested = Some(std::time::Instant::now());
        let mut notice = ExitNotice {
            reason: ExitReason::Stopped,
            status: Some(0),
        };
        log_exit(&notice, requested);
        notice.status = Some(7 << 8);
        log_exit(&notice, requested);
        for status in [Some(libc::SIGKILL), Some(libc::SIGTERM), None] {
            notice.status = status;
            log_exit(&notice, requested);
        }
        notice.status = Some(0);
        log_exit(&notice, None);
        notice.reason = ExitReason::HostExited;
        log_exit(&notice, requested);
        let logs = logs.0.lock().unwrap();
        assert_eq!(
            logs.iter().map(|(level, _)| *level).collect::<Vec<_>>(),
            [
                tracing::Level::INFO,
                tracing::Level::INFO,
                tracing::Level::WARN,
                tracing::Level::WARN,
                tracing::Level::WARN,
                tracing::Level::WARN,
                tracing::Level::WARN
            ]
        );
        assert_eq!(logs[2].1["signal_name"], "Some(\"SIGKILL\")");
        assert_eq!(logs[3].1["signal_name"], "Some(\"SIGTERM\")");
        assert!(logs[0].1["stop_ms"].starts_with("Some("));
        assert_eq!(logs[5].1["stop_ms"], "None");
    }
}

/// The answer to a plugin request the holder sent again (`resent`: an earlier attachment
/// may already have run it) that must not reach the plugin's answerer a second time, or
/// `None` to pass it to the route handler. Only an `execute` request without a nonempty
/// call key is held back: there is no key to look up a durable call record, so repeating
/// the call could run it twice. It is answered as a call that may have run. Every other
/// request uses the route's normal handling, including any replay checks there.
fn resent_answer(
    execute_routes: &[&str],
    method: &str,
    path: &str,
    body: &str,
) -> Option<(u16, Value)> {
    use base64::Engine;
    let route = path.split('?').next().unwrap_or_default();
    if method != "POST" || !execute_routes.contains(&route) {
        return None;
    }
    let value = base64::engine::general_purpose::STANDARD
        .decode(body)
        .ok()
        .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
        .unwrap_or(Value::Null);
    if value["call_key"]
        .as_str()
        .is_some_and(|key| !key.is_empty())
    {
        return None;
    }
    Some((
        200,
        json!({"result": {
            "outcome": "outcome_unknown",
            "code": "request_resent",
            "message": "this call may have run; check its effects before repeating it",
        }}),
    ))
}

/// The answer to one plugin request, answered by `plugin`, or `503 recovering` while this
/// module has none: a `POST` whose body is JSON, by its path, or a `GET` (a long poll whose
/// question is its query), by its path and query with a null body.
async fn answer_plugin(
    plugin: Option<PluginAnswerer>,
    method: &str,
    path: &str,
    headers: Vec<(String, String)>,
    body: &str,
) -> (u16, Value) {
    use base64::Engine;
    let Some(plugin) = plugin else {
        return (503, json!({"error": "recovering"}));
    };
    if method == "GET" {
        return plugin(path.to_owned(), headers, Value::Null).await;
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
    plugin(path, headers, value).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::Engine;

    /// A request that waits when the connection ends is told so then, and one sent afterwards at
    /// once. Neither waits out its time limit.
    #[tokio::test]
    async fn requests_fail_as_soon_as_the_holders_connection_ends() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let stream = tokio::net::TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (holder, _) = listener.accept().await.unwrap();
        let (reader, writer) = holders::halves_for_test(stream);
        let replies = Arc::new(Mutex::new(Replies::default()));
        let (ended_sender, ended) = tokio::sync::watch::channel(None);
        let (events, _events) = tokio::sync::mpsc::unbounded_channel();
        let waiting = replies.lock().unwrap().register(1);
        let read = tokio::spawn(read(
            reader,
            Arc::new(tokio::sync::Mutex::new(writer)),
            replies.clone(),
            ended_sender,
            ReadContext {
                events: events.into(),
                revoke_relay: None,
                execute_routes: &[],
            },
            None,
        ));
        drop(holder);
        let within = std::time::Duration::from_secs(5);
        let told = tokio::time::timeout(within, waiting).await;
        assert!(told.expect("the waiting request is told").is_err());
        assert!(matches!(*ended.borrow(), Some(End::Lost(_))));
        read.await.unwrap();
        let later = replies.lock().unwrap().register(2);
        assert!(later.await.is_err());
    }

    fn body(value: serde_json::Value) -> String {
        base64::engine::general_purpose::STANDARD.encode(value.to_string())
    }

    /// A tool call's `execute` with no call key that the holder sends again is answered as
    /// one that may have run and never reaches the answerer; one with a call key, a request
    /// sent for the first time and every other route reach it as before.
    #[test]
    fn only_a_resent_execute_with_no_call_key_is_held_back() {
        let keyless = body(json!({"call_id": "call_1", "tool": "bash", "args": {}}));
        let keyed = body(json!({"call_id": "call_1", "call_key": "msg_1/call_1", "tool": "bash"}));
        let execute_routes = ["/oc2/tools/execute", "/pi/tools/execute"];
        for route in execute_routes {
            let (status, answer) =
                resent_answer(&execute_routes, "POST", route, &keyless).expect(route);
            assert_eq!(status, 200);
            assert_eq!(answer["result"]["outcome"], "outcome_unknown", "{answer}");
            assert_eq!(answer["result"]["code"], "request_resent", "{answer}");
            assert!(
                resent_answer(&execute_routes, "POST", route, &keyed).is_none(),
                "{route}"
            );
        }
        for route in [
            "/oc2/tools/wait",
            "/oc2/tools/cancel",
            "/oc2/surface",
            "/pi/step",
            "/pi/open",
        ] {
            assert!(
                resent_answer(&execute_routes, "POST", route, &keyless).is_none(),
                "{route}"
            );
        }
        assert!(resent_answer(&execute_routes, "GET", "/oc2/tools/execute", "").is_none());
    }
}
