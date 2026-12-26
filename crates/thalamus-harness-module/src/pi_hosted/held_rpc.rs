//! Pi's RPC messages carried over a holder attachment.

use super::rpc::PiRpc;
use serde_json::Value;
use std::sync::Arc;
use thalamus_holder::{
    attached::{Attached, EventSink, HeldEvent, MutateError},
    client::Mutation,
    protocol::{OpRecord, OpState},
};
use tokio::sync::watch;

/// The queue a held Pi's records take from its holder attachment to [`held_rpc`]. Pi's
/// progress records ([`super::rpc::is_progress`]) are left out of it.
pub(super) fn held_events() -> (EventSink, tokio::sync::mpsc::UnboundedReceiver<HeldEvent>) {
    let (sender, events) = tokio::sync::mpsc::unbounded_channel();
    let unused = super::rpc::is_progress;
    (EventSink::LinesExcept { sender, unused }, events)
}

/// A held head's RPC pipe, carried by its holder attachment: Pi's records come in as the
/// holder's events, and each command goes out as one `mutate` line, its id carrying this
/// instance's generation. Once a line may be partly written, or the holder refuses lines
/// behind one that may be, no more lines are written and `broken` says why.
pub(crate) fn held_rpc(
    name: &str,
    attached: Arc<Attached>,
    mut events: tokio::sync::mpsc::UnboundedReceiver<HeldEvent>,
    broken: Arc<watch::Sender<Option<String>>>,
) -> Arc<PiRpc> {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
    let generation = attached.generation;
    let (stdout, mut feed) = tokio::io::duplex(1 << 20);
    let (stdin, drain) = tokio::io::duplex(1 << 20);
    // Each command's id is its holder op id, and the holder answers an op id it has seen
    // from its op record without writing the line again. So every pipe takes ids of its
    // own: a pipe made for a later attach at the same generation (after a lost link, or
    // an adopted Pi that didn't serve yet) must not reuse an earlier pipe's ids.
    static PIPES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let pipe = PIPES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let rpc = PiRpc::spawn_with_ids(
        name,
        format!("thalamus-g{generation}-p{pipe}"),
        stdout,
        stdin,
    );
    rpc.bind_holder(attached.clone());
    let reread = Arc::downgrade(&rpc);
    tokio::spawn(async move {
        while let Some(event) = events.recv().await {
            match event {
                HeldEvent::Event(data) => {
                    if feed.write_all(data.as_bytes()).await.is_err()
                        || feed.write_all(b"\n").await.is_err()
                    {
                        return;
                    }
                }
                // Pi's records since the last one taken are gone from the holder's buffer,
                // and a busy flag read from them may be stale: Pi's state is read again.
                HeldEvent::CatchUp { .. } => read_state_again(&reread),
            }
        }
        // The attachment ended: Pi's stdout, as this instance sees it, ends with it.
    });
    let head = name.to_owned();
    let outcomes = Arc::downgrade(&rpc);
    tokio::spawn(async move {
        let mut lines = tokio::io::BufReader::new(drain).lines();
        let mut written = 0u64;
        while let Ok(Some(line)) = lines.next_line().await {
            written += 1;
            let Some(mutation) = line_mutation(generation, pipe, written, &line) else {
                continue;
            };
            if !fits_holder_line(&line, &mutation) {
                // The holder would refuse the line as a framing error and end this
                // attachment, with every other command on it. Not sending it leaves Pi's
                // stdin as it was, so the next command can still go.
                tracing::warn!(target: "pi_hosted", head = %head, op = %mutation.op_id, bytes = line.len(),
                    "a command to the held Pi head is longer than its holder takes; it is not sent");
                if let Some(rpc) = outcomes.upgrade() {
                    rpc.never_sent(&mutation.op_id);
                }
                continue;
            }
            let written = attached
                .mutate(mutation, super::rpc::COMMAND_DEADLINE)
                .await;
            if let (Ok(op), Some(rpc)) = (&written, outcomes.upgrade()) {
                rpc.not_written(op);
            }
            if let Some(why) = stdin_broken(&written) {
                tracing::warn!(target: "pi_hosted", head = %head, %why,
                    "the held Pi head's stdin can carry no more commands");
                broken.send_replace(Some(why));
                return;
            }
            match written {
                Ok(op) if op.result.as_ref().is_some_and(|r| r["written"] == true) => {}
                Ok(op) => {
                    tracing::warn!(target: "pi_hosted", head = %head, state = ?op.state, result = ?op.result,
                        "a command to the held Pi head wasn't written");
                }
                Err(error) => {
                    tracing::warn!(target: "pi_hosted", head = %head, %error,
                        "a command to the held Pi head couldn't be sent to its holder");
                }
            }
        }
    });
    rpc
}

/// The holder mutation that writes `line`, the `written`th line of pipe `pipe` made at
/// `generation`, to the held Pi's stdin; `None` for a line that isn't JSON. Its op id is
/// the command's own id, which the RPC client numbers per pipe, or else the pipe's own
/// count of lines: either way no other line, from this pipe, a later pipe at the same
/// generation or a later generation, takes it. So it is sent only this once, and the
/// holder drops its record once the line is written.
pub(super) fn line_mutation(
    generation: u64,
    pipe: u64,
    written: u64,
    line: &str,
) -> Option<Mutation> {
    let mut body = serde_json::from_str::<Value>(line).ok()?;
    let subject = body
        .as_object_mut()?
        .remove(super::rpc::DELIVERY_SUBJECT)
        .and_then(|subject| subject.as_str().map(str::to_owned));
    let op_id = body["id"]
        .as_str()
        .filter(|id| id.starts_with("thalamus-"))
        .map(str::to_owned)
        .unwrap_or_else(|| format!("g{generation}-p{pipe}-line-{written}"));
    Some(Mutation {
        op_id,
        fingerprint: crate::pi_head::launch_hash(line),
        // A line only partly written corrupts the next one. The holder records such a
        // write as `unknown`, and refuses every later line naming this conflict key, so
        // nothing more is written after it.
        conflict: Some("stdin".into()),
        method: "LINE".into(),
        path: String::new(),
        body: Some(body),
        once: true,
        subject,
    })
}

/// Room in a holder `mutate` line for everything but the command's own bytes, its op id,
/// fingerprint and delivery subject: the message's field names, its request id and
/// generation, its conflict key and method, and the newline.
const MUTATION_FIELDS_BYTES: usize = 256;

/// Whether `mutation`, made from the command line `line` ([`line_mutation`]), fits the
/// holder's control line ([`thalamus_holder::protocol::MAX_LINE`]). The mutation carries the
/// command without its delivery subject, so `line` bounds the command's part of it.
pub(super) fn fits_holder_line(line: &str, mutation: &Mutation) -> bool {
    let envelope = MUTATION_FIELDS_BYTES
        + mutation.op_id.len()
        + mutation.fingerprint.len()
        + mutation.subject.as_ref().map_or(0, String::len);
    line.len() + envelope <= thalamus_holder::protocol::MAX_LINE
}

/// Why Pi's stdin can carry no more lines after `written`, one line's outcome: the line
/// may be partly written (its op is `unknown`), or the holder refused it behind an earlier
/// line that may be. Pi would read the next line run together with the partial one, so
/// nothing more can go down that pipe.
pub(super) fn stdin_broken(written: &Result<OpRecord, MutateError>) -> Option<String> {
    match written {
        Ok(op) if op.state == OpState::Unknown => Some(format!(
            "command {} to Pi's stdin may be partly written",
            op.op_id
        )),
        Err(MutateError::Refused { code, message })
            if code == thalamus_holder::protocol::code::BLOCKED_BY_UNKNOWN =>
        {
            Some(format!(
                "Pi's stdin is held back behind a command that may be partly written: {message}"
            ))
        }
        _ => None,
    }
}

/// Why Pi's stdin can carry no more lines, from the ops its holder handed over at an
/// attach: a line an earlier instance sent that may be partly written.
pub(super) fn stdin_broken_at_handover(ops: &[OpRecord]) -> Option<String> {
    ops.iter()
        .find(|op| op.conflict.as_deref() == Some("stdin") && op.state == OpState::Unknown)
        .map(|op| {
            format!(
                "command {} an earlier instance sent to Pi's stdin may be partly written",
                op.op_id
            )
        })
}

/// Ask the Pi behind `rpc` for its state, on its own task: some of Pi's records were lost
/// (the holder's buffer overflowed), so the busy flag read from them may be stale, and Pi's
/// answer sets it again.
pub(crate) fn read_state_again(rpc: &std::sync::Weak<PiRpc>) {
    let Some(rpc) = rpc.upgrade() else {
        return;
    };
    tokio::spawn(async move {
        if let Err(error) = rpc.get_state().await {
            tracing::warn!(target: "pi_hosted", %error,
                "a held Pi head's state couldn't be read after a catch-up");
        }
    });
}
