use super::{flags, refusal_frame, Error, ErrorBody, Frame, FrameType, WRITE_TIMEOUT};
use crate::runner::{harness_move, Refusal};
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    future::Future,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex, MutexGuard,
    },
    time::Duration,
};
use subc_protocol::{
    error_codes::{OPERATOR_DECLINED, OPERATOR_PRESENCE_UNAVAILABLE},
    session::{OperatorConfirmKind, OperatorConfirmReply, OperatorConfirmRequest},
};
use tokio::sync::{mpsc, oneshot};

#[cfg(test)]
mod tests;

const TIMEOUT: Duration = Duration::from_secs(290);
/// `detail.reason` when the question was shown and nobody answered it within [`TIMEOUT`].
const NOT_ANSWERED: &str = "not_answered_in_time";
/// `detail.reason` of a `busy` refusal: the same operation waits for its answer.
const ALREADY_ASKING: &str = "already_asking";
/// `detail.reason` of a `busy` refusal: too many other operations wait for theirs.
const TOO_MANY_QUESTIONS: &str = "too_many_questions";
// Small correlations are reserved for settings and drain; claims start at 1 << 63.
static NEXT_CORRELATION: AtomicU64 = AtomicU64::new(1 << 62);

type Caller = (u16, u32, u64);

/// How many questions wait for the person at once, each about another operation. Every one
/// holds a request open until it is answered, and nobody reads a pile of them with care.
const MAX_OPEN: usize = 4;

struct Pending {
    caller: Caller,
    operation: String,
    reply: Option<oneshot::Sender<Frame>>,
}

/// Each control connection owns its own waiters. An in-place daemon upgrade opens a new
/// connection, so its replies cannot authorize calls made on the old connection.
#[derive(Default)]
pub(super) struct Confirmations(Mutex<HashMap<u64, Pending>>);

impl Confirmations {
    fn pending(&self) -> MutexGuard<'_, HashMap<u64, Pending>> {
        self.0.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// The question whether the person wants `operation`, not sent yet; or why it can't be
    /// asked while others are open.
    pub(super) fn ask(
        self: &Arc<Self>,
        tx: &mpsc::Sender<Frame>,
        caller: &Frame,
        operation: &str,
        summary: String,
    ) -> Result<Result<Question, Refusal>, Error> {
        let corr = NEXT_CORRELATION.fetch_add(1, Ordering::Relaxed);
        let header = &caller.header;
        let request = OperatorConfirmRequest::new(summary, header.channel, header.epoch)
            .with_kind(Some(OperatorConfirmKind::Operation))
            .with_operation(Some(operation.into()));
        let frame = Frame::build_with_version(
            header.ver,
            FrameType::Request,
            flags(),
            0,
            0,
            corr,
            serde_json::to_vec(&request)?,
        )?;
        let (reply, received) = oneshot::channel();
        // Register before spawning the work: the next frame may cancel this request.
        let mut pending = self.pending();
        if let Some(refusal) = no_room(&pending, operation) {
            return Ok(Err(refusal));
        }
        pending.insert(
            corr,
            Pending {
                caller: (header.channel, header.epoch, header.corr),
                operation: operation.to_owned(),
                reply: Some(reply),
            },
        );
        drop(pending);
        Ok(Ok(Question {
            confirmed: self.clone(),
            tx: tx.clone(),
            frame: Some(frame),
            received,
            corr,
            version: header.ver,
            waiting_on_daemon: false,
        }))
    }

    pub(super) fn receive(&self, frame: &Frame) -> bool {
        let header = &frame.header;
        if header.channel != 0
            || header.epoch != 0
            || !matches!(header.ty, FrameType::Response | FrameType::Error)
        {
            return false;
        }
        let mut pending = self.pending();
        let Some(pending) = pending.get_mut(&header.corr) else {
            return false;
        };
        if let Some(reply) = pending.reply.take() {
            let _ = reply.send(frame.clone());
        }
        true
    }

    pub(super) fn cancel(&self, frame: &Frame) {
        let header = &frame.header;
        self.pending()
            .retain(|_, pending| pending.caller != (header.channel, header.epoch, header.corr));
    }

    pub(super) fn close_route(&self, (channel, epoch): (u16, u32)) {
        self.pending().retain(|_, pending| {
            let (c, e, _) = pending.caller;
            (c, e) != (channel, epoch)
        });
    }
}

fn no_room(open: &HashMap<u64, Pending>, operation: &str) -> Option<Refusal> {
    // One that was answered is kept until its own task has read the answer.
    let waiting: Vec<_> = open.values().filter(|open| open.reply.is_some()).collect();
    let (reason, why) = if waiting.iter().any(|other| other.operation == operation) {
        (
            ALREADY_ASKING,
            format!("{operation} already waits for the person to confirm it; answer that question first"),
        )
    } else if waiting.len() >= MAX_OPEN {
        (
            TOO_MANY_QUESTIONS,
            format!("{MAX_OPEN} other operations already wait for the person to confirm them; answer one of those questions first"),
        )
    } else {
        return None;
    };
    Some(Refusal::new("busy", &why, Some(json!({"reason": reason}))))
}

pub(super) struct Question {
    confirmed: Arc<Confirmations>,
    tx: mpsc::Sender<Frame>,
    frame: Option<Frame>,
    received: oneshot::Receiver<Frame>,
    corr: u64,
    version: u8,
    waiting_on_daemon: bool,
}

impl Question {
    async fn wait(mut self) -> Result<(), Refusal> {
        let response = tokio::time::timeout(TIMEOUT, async {
            let permit = tokio::select! {
                _ = &mut self.received => return None,
                permit = self.tx.reserve() => permit.ok()?,
            };
            {
                let pending = self.confirmed.pending();
                if !pending.contains_key(&self.corr) {
                    return None;
                }
                permit.send(self.frame.take()?);
            }
            self.waiting_on_daemon = true;
            (&mut self.received).await.ok()
        })
        .await;
        match response {
            Ok(Some(reply)) => {
                self.waiting_on_daemon = false;
                // The caller can cancel after the reader delivers a reply but before this
                // task sees it. Only a reply to a question still in flight may authorize.
                if self.confirmed.pending().remove(&self.corr).is_none() {
                    return Err(cancelled());
                }
                if reply.header.ty == FrameType::Error {
                    if let Ok(error) = serde_json::from_slice::<ErrorBody>(&reply.body) {
                        return Err(Refusal::new(&error.code, &error.message, error.detail));
                    }
                } else if serde_json::from_slice::<OperatorConfirmReply>(&reply.body)
                    .is_ok_and(|reply| reply.outcome == "confirmed")
                {
                    return Ok(());
                }
                Err(unavailable())
            }
            Ok(None) => Err(cancelled()),
            Err(_) if self.waiting_on_daemon => Err(Refusal::new(
                OPERATOR_PRESENCE_UNAVAILABLE,
                "Nobody answered the confirmation in time",
                Some(json!({"reason": NOT_ANSWERED})),
            )),
            Err(_) => Err(unavailable()),
        }
    }
}

impl Drop for Question {
    fn drop(&mut self) {
        self.confirmed.pending().remove(&self.corr);
        if self.waiting_on_daemon {
            let Ok(cancel) = Frame::build_with_version(
                self.version,
                FrameType::Cancel,
                flags(),
                0,
                0,
                self.corr,
                Vec::new(),
            ) else {
                return;
            };
            if let Err(mpsc::error::TrySendError::Full(cancel)) = self.tx.try_send(cancel) {
                let tx = self.tx.clone();
                tokio::spawn(async move {
                    let _ = tokio::time::timeout(WRITE_TIMEOUT, tx.send(cancel)).await;
                });
            }
        }
    }
}

fn cancelled() -> Refusal {
    Refusal::new(OPERATOR_DECLINED, "The confirmation was withdrawn", None)
}

fn unavailable() -> Refusal {
    Refusal::new(
        OPERATOR_PRESENCE_UNAVAILABLE,
        "The daemon did not confirm the requested operation",
        None,
    )
}

pub(super) async fn then(
    frame: &Frame,
    question: Option<Question>,
    operation: impl Future<Output = Result<Frame, Error>>,
) -> Result<Frame, Error> {
    if let Some(question) = question {
        if let Err(refusal) = question.wait().await {
            return refusal_frame(frame, &refusal);
        }
    }
    operation.await
}

pub(super) fn retention_summary(request: &crate::runner::retention::apply::Request) -> String {
    let action = if request.dry_run { "Preview" } else { "Apply" };
    let target = match request.sessions.as_slice() {
        [session] => format!("chat {}", label(Some(session.as_str()))),
        sessions => format!("{} chats", sessions.len()),
    };
    let policy = request.policy["keep"]["days"].as_u64().map_or_else(
        || "the retention policy".into(),
        |days| format!("a {days}-day retention policy"),
    );
    format!("{action} {policy} for {target}")
}

pub(super) fn summary(operation: &str, body: &[u8]) -> String {
    let body: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
    let params = &body["params"];
    let preview = params["dry_run"].as_bool().unwrap_or(false);
    let chat = || label(params["session_ref"].as_str());
    match operation {
        crate::agent_streams::RESTORE_OPERATION => {
            let action = if preview {
                "Preview restoring"
            } else {
                "Restore"
            };
            let target = match params["sessions"].as_array().map(Vec::as_slice) {
                Some([session]) => format!("chat {}", label(session.as_str())),
                Some(sessions) => format!("{} selected chats", sessions.len()),
                None => "all backed-up chats".into(),
            };
            format!("{action} missing harness data for {target} from saved chat records")
        }
        harness_move::TRANSLATE => {
            let action = if preview {
                "Preview moving"
            } else {
                "Prepare to move"
            };
            let harness = match params["to"].as_str() {
                Some("opencode2") => "OpenCode",
                Some("claude-code") => "Claude Code",
                _ => "another harness",
            };
            format!("{action} chat {} to {harness}", chat())
        }
        harness_move::ABORT => format!("Cancel the unfinished move of chat {}", chat()),
        harness_move::RESET_DESTINATION => {
            format!("Erase the staged destination for chat {}", chat())
        }
        crate::repair_hidden_pi_replies::OPERATION => {
            let count = params["ordinals"].as_array().map_or(0, Vec::len);
            format!(
                "Repair the hidden Pi reply index for {count} selected rows in chat {}",
                chat()
            )
        }
        crate::scenario_copy::OPERATION => {
            format!(
                "Copy the completed history of OpenCode chat {}",
                label(params["session"].as_str())
            )
        }
        _ => unreachable!("only operator writes have confirmation summaries"),
    }
}

fn label(id: Option<&str>) -> String {
    let Some(id) = id.filter(|id| !id.is_empty()) else {
        return "named in the request".into();
    };
    // Escape controls and invisible formatting before the daemon displays this identifier.
    // Bound the visible label so a caller cannot exceed the 200-character summary limit.
    let mut chars = id.chars().flat_map(|c| match c {
        '\u{200b}'..='\u{200f}'
        | '\u{2028}'..='\u{202e}'
        | '\u{2060}'..='\u{2069}'
        | '\u{feff}' => c.escape_unicode().to_string().chars().collect::<Vec<_>>(),
        _ => c.escape_debug().collect(),
    });
    let mut text: String = chars.by_ref().take(110).collect();
    if chars.next().is_some() {
        text.push('…');
    }
    format!("\"{text}\"")
}
