//! Live frames of a Claude Code response, passed from the gateway to the runner as
//! display deltas while the response streams.

use super::*;
use crate::claude_code::gateway::LiveFrame;

/// Pass the live frames of `session`'s responses, as the gateway saw them stream
/// ([`LiveFrame`]), on to the runner, in order: each content block's start, then the
/// display deltas readers follow an answer by (its text and reasoning, by content block),
/// under the provider message id its stored answer carries. Frames that arrived together
/// go in one batch, with a block's consecutive words joined.
///
/// Before the first words of a response go, the runner is brought up to date with the
/// session file ([`ClaudeCodeHost::before_response`]), so the run the response belongs
/// to has started, and the messages before it are stored, ahead of its words. A response
/// that ended without reaching its end (cut, failed or interrupted) may be stored as far
/// as Claude Code got it, with the next request, or never: once any of its words went
/// out, they wait for the session file, and a display reset withdraws them if its message
/// isn't stored by then. A reply that a person stopped is withdrawn with the end of its run
/// instead: its stream can close after that end, when another reply may be streaming.
pub(super) async fn forward_live(
    host: Weak<ClaudeCodeHost>,
    session: Weak<Session>,
    mut frames: tokio::sync::mpsc::UnboundedReceiver<LiveFrame>,
) {
    // The responses whose words went out and whose end hasn't come yet.
    let mut shown = std::collections::BTreeSet::new();
    // The answer the last response that reached its end wrote: the next response's
    // words wait for it to be stored.
    let mut previous: Option<String> = None;
    while let Some(first) = frames.recv().await {
        let mut taken = vec![first];
        while let Ok(more) = frames.try_recv() {
            taken.push(more);
        }
        let (Some(host), Some(session)) = (host.upgrade(), session.upgrade()) else {
            return;
        };
        let Some(runner) = host.runner() else {
            continue;
        };
        let mut batch: Vec<Value> = Vec::new();
        for frame in taken {
            match frame {
                LiveFrame::Started { .. } => {
                    // The words of an earlier response go out first.
                    send_live(&runner, &session, std::mem::take(&mut batch)).await;
                    host.before_response(&session, previous.as_deref()).await;
                }
                LiveFrame::BlockStarted {
                    message,
                    index,
                    block,
                    call,
                } => {
                    let Ok(position) = u32::try_from(index) else {
                        continue;
                    };
                    // An announced block is withdrawn like words if its response is never
                    // stored.
                    shown.insert(message.clone());
                    let tool = call.as_ref().map(|(id, name)| (id.as_str(), name.as_str()));
                    batch.push(crate::bridge::shim_v4::block_started(
                        crate::bridge::shim_v4::BlockMessage::Mid(&message),
                        position,
                        block,
                        tool,
                    ));
                }
                LiveFrame::Delta {
                    message,
                    index,
                    reasoning,
                    text,
                } => {
                    shown.insert(message.clone());
                    let kind = if reasoning {
                        "reasoning_delta"
                    } else {
                        "text_delta"
                    };
                    let part = index.to_string();
                    if let Some(last) = batch.last_mut().filter(|last| {
                        last["event"]["type"] == kind
                            && last["event"]["mid"] == message.as_str()
                            && last["event"]["part"] == part.as_str()
                    }) {
                        let joined =
                            format!("{}{text}", last["event"]["delta"].as_str().unwrap_or(""));
                        last["event"]["delta"] = json!(joined);
                    } else {
                        batch.push(json!({"kind": "display", "event": {"type": kind,
                            "mid": message, "part": part, "delta": text}}));
                    }
                }
                LiveFrame::ToolInput {
                    message,
                    index,
                    call,
                    name,
                    text,
                } => {
                    shown.insert(message.clone());
                    let part = index.to_string();
                    if let Some(last) = batch.last_mut().filter(|last| {
                        last["event"]["type"] == "tool_input_delta"
                            && last["event"]["mid"] == message.as_str()
                            && last["event"]["part"] == part.as_str()
                    }) {
                        let joined =
                            format!("{}{text}", last["event"]["delta"].as_str().unwrap_or(""));
                        last["event"]["delta"] = json!(joined);
                    } else {
                        // Every chunk names the tool; the runner keeps the name only on the
                        // first chunk a reader gets of the call.
                        batch.push(json!({"kind": "display", "event": {
                            "type": "tool_input_delta", "mid": message, "part": part,
                            "tool_call_id": call, "tool_name": name, "delta": text}}));
                    }
                }
                LiveFrame::Ended { message, complete } => {
                    if runner.block_order_on(crate::runner::host::CLAUDE_CODE) {
                        batch.push(crate::bridge::shim_v4::display_ended(&message));
                    }
                    if shown.remove(&message) && !complete {
                        // Claude Code may still store what it got of the response, with the
                        // next request; until it does, or if it never does, its words stay
                        // or go. So the words wait for the file, and are withdrawn only if
                        // the response's message isn't stored by then.
                        send_live(&runner, &session, std::mem::take(&mut batch)).await;
                        host.before_response(&session, Some(&message)).await;
                        let stays = |read: Result<bool, _>| read.unwrap_or(true);
                        if !stays(runner.holds_message(&session.reference, &message))
                            && !stays(runner.is_stopped_reply(&session.reference, &message))
                        {
                            batch.push(
                                json!({"kind": "display", "event": {"type": "display_reset"}}),
                            );
                        }
                    }
                    if complete {
                        previous = Some(message);
                    }
                }
            }
        }
        send_live(&runner, &session, batch).await;
    }
}

/// Hand `batch`, a session's live frames, to the runner. Live words are best-effort: a
/// batch the runner can't take is dropped, and the stored answer still reaches readers.
async fn send_live(runner: &Runner, session: &Session, batch: Vec<Value>) {
    if batch.is_empty() {
        return;
    }
    let batch = crate::bridge::shim_v4::EventBatch { batch, gap: false };
    if let Err(error) = runner.ingest_events(&session.reference, batch).await {
        tracing::debug!(target: "claude_code", session = %session.reference, error,
            "a response's live words weren't taken");
    }
}
