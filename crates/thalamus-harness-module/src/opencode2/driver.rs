//! Brings each hosted session's finished messages into the runner. The server's event
//! stream says when a session changed; the driver then reads the session's newest messages
//! through the API until it reaches one the runner already stored, and hands the new ones
//! to the runner, oldest first, in batches. A message is handed over only
//! once it is finished, so an assistant message still being written waits for the next
//! pass. Events missed while the stream was down are covered by a pass over every session
//! when it reconnects.
//!
//! The same stream carries a reply's text while the model writes it. The driver passes it
//! on as live display frames under the reply's message id ([`live`]), so readers see the
//! words before the message is stored; the stored message then replaces them.
use super::Opencode2Host;
use crate::bridge::shim_v4::{Batch, Message, WindowIngest};
use crate::runner::store::entry_codec::opencode2::model_role;
use crate::runner::Runner;
use http_body_util::BodyExt;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::Notify;

/// Messages per page read from the server, and per batch handed to the runner.
const PAGE: u32 = 100;
/// The first page of a pass, newest first. Most passes find the newest message already
/// stored, and an operation starts one on every call, so the first read asks for only a
/// few messages; a later page asks for [`PAGE`].
const FIRST_PAGE: u32 = 8;
const BATCH: usize = 500;
/// How soon a session still running is looked at again.
const BUSY_RECHECK: std::time::Duration = std::time::Duration::from_millis(500);

/// Per session, for tests: how many passes reported to the runner, and how many messages
/// passes read from the server.
#[cfg(test)]
pub(crate) static PASS_COUNTS: std::sync::LazyLock<Mutex<HashMap<String, (u64, u64)>>> =
    std::sync::LazyLock::new(Default::default);

pub struct Driver {
    host: Arc<Opencode2Host>,
    runner: Weak<Runner>,
    /// One wake-up per session; a wake-up while a pass runs makes exactly one more pass.
    wakes: Mutex<HashMap<String, Arc<Notify>>>,
    /// One pass at a time per session, whether a wake-up or a caller started it.
    passes: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// Per session, the queue of live frames its task hands the runner in order.
    live: Mutex<HashMap<String, tokio::sync::mpsc::UnboundedSender<Value>>>,
    /// Per session, the rows newer than the newest stored message that the last pass
    /// handed the runner, each with a hash of its contents. OpenCode keeps rows the
    /// runner never stores (an `idle` row, an agent or model switch), and they stay
    /// newer than every stored message, so without this every pass would hand them
    /// over again. A row whose contents changed since (an answer still being written)
    /// is handed again.
    handed: Mutex<HashMap<String, HashMap<String, u64>>>,
}

impl Driver {
    pub fn start(host: Arc<Opencode2Host>, runner: Weak<Runner>) -> Arc<Self> {
        let driver = Arc::new(Self {
            host,
            runner,
            wakes: Mutex::new(HashMap::new()),
            passes: Mutex::new(HashMap::new()),
            handed: Mutex::new(HashMap::new()),
            live: Mutex::new(HashMap::new()),
        });
        tokio::spawn(follow(Arc::downgrade(&driver)));
        driver
    }

    /// Schedule a pass over `native`'s messages.
    pub fn wake(self: &Arc<Self>, native: &str) {
        let mut wakes = self.wakes.lock().unwrap();
        if let Some(notify) = wakes.get(native) {
            notify.notify_one();
            return;
        }
        let notify = Arc::new(Notify::new());
        notify.notify_one();
        wakes.insert(native.to_owned(), notify.clone());
        let driver = Arc::downgrade(self);
        let native = native.to_owned();
        tokio::spawn(async move {
            loop {
                notify.notified().await;
                let Some(driver) = driver.upgrade() else {
                    return;
                };
                match driver.pass(&native, false).await {
                    // While the session runs, look again shortly: the server reports a
                    // session idle a little after its last event, and the run ends only
                    // once it is idle.
                    Ok(true) => {
                        drop(driver);
                        tokio::time::sleep(BUSY_RECHECK).await;
                        notify.notify_one();
                    }
                    Ok(false) => {}
                    Err(error) => {
                        tracing::warn!(target: "opencode2", session = %native, %error, "reading a session's new messages failed; the next change retries");
                    }
                }
            }
        });
    }

    /// Pass `event`, one the server published for hosted session `native`, to that
    /// session's live task, which turns the reply events among them into live frames.
    fn live(self: &Arc<Self>, native: &str, event: &Value) {
        if !live::relevant(event) {
            return;
        }
        let mut queues = self.live.lock().unwrap();
        if let Some(queue) = queues.get(native) {
            if queue.send(event.clone()).is_ok() {
                return;
            }
        }
        let (queue, events) = tokio::sync::mpsc::unbounded_channel();
        let _ = queue.send(event.clone());
        queues.insert(native.to_owned(), queue);
        tokio::spawn(live::follow(
            Arc::downgrade(self),
            native.to_owned(),
            events,
        ));
    }

    /// Bring `native`'s new finished messages in now, so what the runner stores is
    /// current before a caller counts on it. When the server has nothing the runner
    /// doesn't hold, nothing else is done: the runner's own state is already current,
    /// and the driver's own passes look after a running session.
    pub(crate) async fn bring_in(&self, native: &str) -> Result<(), crate::Error> {
        self.pass(native, true).await.map(|_| ())
    }

    /// Bring `native`'s new finished messages in. Answers whether the session is still
    /// running. With `quiet`, a pass that finds nothing new and nothing removed stops
    /// there, without reporting to the runner or asking whether the session runs (and
    /// answers `false`).
    async fn pass(&self, native: &str, quiet: bool) -> Result<bool, crate::Error> {
        let lock = self
            .passes
            .lock()
            .unwrap()
            .entry(native.to_owned())
            .or_default()
            .clone();
        let _pass = lock.lock().await;
        let Some(runner) = self.runner.upgrade() else {
            return Ok(false);
        };
        let Some((_, reference)) = self.host.hosted(native) else {
            return Ok(false);
        };
        let Some(client) = self.host.running_client().await else {
            return Ok(false);
        };
        let record = runner
            .session(&reference)
            .map_err(|refusal| format!("{refusal:?}"))?
            .ok_or("session_missing")?;
        // Newest first, back to the newest message the runner holds.
        let newest_held = runner.newest_stored_mid(&reference)?;
        let mut fresh = Vec::new();
        let mut survivor = None;
        let mut cursor: Option<String> = None;
        'pages: loop {
            let size = if cursor.is_none() { FIRST_PAGE } else { PAGE };
            let (rows, cursors) = client
                .messages(native, "desc", cursor.as_deref(), size)
                .await
                .map_err(|error| error.to_string())?;
            #[cfg(test)]
            {
                PASS_COUNTS
                    .lock()
                    .unwrap()
                    .entry(native.to_owned())
                    .or_default()
                    .1 += rows.len() as u64;
            }
            for row in rows {
                let id = row["id"].as_str().ok_or("message without an id")?;
                if runner.message_stored(&reference, id)? {
                    survivor = Some(id.to_owned());
                    break 'pages;
                }
                fresh.push(row);
            }
            match cursors["next"].as_str() {
                Some(next) => cursor = Some(next.to_owned()),
                None => break,
            }
        }
        fresh.reverse();
        let removed = newest_held.is_some() && survivor != newest_held;
        let hashes: HashMap<String, u64> = fresh
            .iter()
            .filter_map(|row| Some((row["id"].as_str()?.to_owned(), row_hash(row))))
            .collect();
        let unchanged = self.handed.lock().unwrap().get(native) == Some(&hashes);
        if quiet && unchanged && !removed {
            return Ok(false);
        }
        #[cfg(test)]
        {
            PASS_COUNTS
                .lock()
                .unwrap()
                .entry(native.to_owned())
                .or_default()
                .0 += 1;
        }
        let mut lineage = record.lineage;
        // OpenCode removes a session's newest messages when a person undoes turns. The
        // newest message the server still has that the runner stored isn't the newest
        // one the runner stored, or none survived: the runner keeps only the survivors.
        if removed {
            let survivors: Vec<Value> = match &survivor {
                Some(id) => {
                    let rows = self
                        .host
                        .finished_messages(native)
                        .await
                        .map_err(|error| format!("{error:?}"))?;
                    let through = rows
                        .iter()
                        .position(|row| row["id"].as_str() == Some(id.as_str()))
                        .ok_or("the surviving message is missing from the transcript")?;
                    rows.into_iter()
                        .take(through + 1)
                        .filter(|row| model_role(row).is_some())
                        .collect()
                }
                None => Vec::new(),
            };
            tracing::info!(target: "opencode2", session = %native, survivors = survivors.len(), "messages the runner held were removed; keeping the survivors on a new history line");
            runner.keep_surviving_history(&reference, survivors).await?;
            lineage = runner
                .session(&reference)
                .map_err(|refusal| format!("{refusal:?}"))?
                .ok_or("session_missing")?
                .lineage;
        }
        let host = self.host.clone();
        ingest(&runner, &reference, &lineage, fresh, |id, mid| {
            host.land(id, mid)
        })
        .await?;
        self.handed
            .lock()
            .unwrap()
            .insert(native.to_owned(), hashes);
        if removed {
            // The provider hears of the removal even when nothing new was written.
            runner.compaction_wrote(&reference);
        }
        Ok(client.active(native).await.unwrap_or(false))
    }
}

/// Hand `fresh`, the session's messages newer than any the runner holds (oldest first),
/// to the runner, as the driver does after each read. A message the runner delivered
/// names its delivery, and `land` settles that receipt before the runner reads the
/// message, so the run it belongs to knows its prompt arrived. Messages up to the first
/// unfinished reply are stored; the rest wait for a later pass.
pub(crate) async fn ingest(
    runner: &Arc<Runner>,
    reference: &str,
    lineage: &str,
    fresh: Vec<Value>,
    land: impl Fn(&str, &str) -> Result<(), crate::Error>,
) -> Result<(), crate::Error> {
    for row in &fresh {
        let delivery = &row["metadata"][crate::runner::store::entry_codec::opencode2::DELIVERY_KEY];
        if let (Some(id), Some(mid)) = (delivery["delivery_id"].as_str(), row["id"].as_str()) {
            if let Err(error) = land(id, mid) {
                tracing::warn!(target: "opencode2", session = %reference, delivery = %id, %error, "a delivered message's receipt did not land");
            }
        }
    }
    let mut messages = Vec::new();
    let mut replies = Vec::new();
    for row in fresh {
        if model_role(&row).is_none() {
            continue;
        }
        if row["type"] == "assistant" && !row["time"]["completed"].is_number() {
            break;
        }
        if row["type"] == "assistant" {
            replies.push(row.clone());
        }
        messages.push(message(row)?);
    }
    let wrote = !messages.is_empty();
    while !messages.is_empty() {
        let rest = messages.split_off(messages.len().min(BATCH));
        let batch = Batch {
            lineage: lineage.to_owned(),
            base: None,
            messages,
            steps: Vec::new(),
            refusal: None,
            resync: None,
        };
        runner.batch(reference, batch).await?;
        messages = rest;
    }
    // Each reply's output references: the tagged tool outputs the model named in its
    // reply, resolved against the part numbers its own request showed it. Also called
    // with no new reply, so references left unresolved by a failure or a restart are
    // finished on the session's next pass.
    runner
        .record_opencode2_output_refs(reference, &replies)
        .await;
    // The stored replies replace the live text readers were shown while they were written.
    runner.finish_live(
        reference,
        replies.iter().filter_map(|row| row["id"].as_str()),
    );
    runner.host_reported(reference).await;
    // A user message's `message_started` event is held until the message is stored and
    // the send that delivered it is bound to it, so its sender reads back; any held
    // start that is now complete goes out.
    runner.settle_held_starts(reference);
    // The session's compaction provider hears of what was written.
    if wrote {
        runner.compaction_wrote(reference);
    }
    Ok(())
}

fn message(row: Value) -> Result<Message, crate::Error> {
    Ok(Message {
        mid: row["id"]
            .as_str()
            .ok_or("message without an id")?
            .to_owned(),
        live: false,
        point_read: false,
        tag_rendered: None,
        digest: crate::runner::store::transcript::digest(&row),
        model_digest: None,
        edit: None,
        tags: Vec::new(),
        message: row,
    })
}

/// The session an event concerns, wherever the event shape keeps it.
fn event_session(event: &Value) -> Option<&str> {
    ["data", "properties"]
        .iter()
        .find_map(|field| event[*field]["sessionID"].as_str())
        .or_else(|| event["sessionID"].as_str())
}

/// Follow the running server's event stream for as long as the driver lives, waking the
/// session each event names. On every (re)connect, every hosted session gets a pass.
async fn follow(driver: Weak<Driver>) {
    loop {
        let Some(current) = driver.upgrade() else {
            return;
        };
        let Some(client) = current.host.running_client().await else {
            drop(current);
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
            continue;
        };
        let stream = client.events().await;
        for (_, _, native) in current.host.hosted_sessions() {
            current.wake(&native);
        }
        drop(current);
        let Ok(mut body) = stream else {
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
            continue;
        };
        let mut pending = Vec::new();
        while let Some(Ok(frame)) = body.frame().await {
            let Some(bytes) = frame.data_ref() else {
                continue;
            };
            pending.extend_from_slice(bytes);
            while let Some(end) = pending.iter().position(|byte| *byte == b'\n') {
                let line: Vec<u8> = pending.drain(..=end).collect();
                let Some(data) = line.strip_prefix(b"data:") else {
                    continue;
                };
                let Ok(event) = serde_json::from_slice::<Value>(data) else {
                    continue;
                };
                let Some(session) = event_session(&event) else {
                    continue;
                };
                let Some(current) = driver.upgrade() else {
                    return;
                };
                if current.host.hosted(session).is_some() {
                    current.wake(session);
                    current.live(session, &event);
                }
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
}

/// A reply's live text, from the server's event stream to the runner's live frames.
mod live {
    use super::Driver;
    use serde_json::{json, Value};
    use std::collections::HashMap;
    use std::sync::Weak;

    /// The event types that start a reply, add a content item to it or stream its text.
    const TYPES: &[&str] = &[
        "session.step.started",
        "session.text.started",
        "session.reasoning.started",
        "session.tool.input.started",
        "session.text.delta",
        "session.reasoning.delta",
        "session.message.content.updated",
    ];

    pub(super) fn relevant(event: &Value) -> bool {
        event["type"]
            .as_str()
            .is_some_and(|kind| TYPES.contains(&kind))
    }

    /// Where a reply's streamed fragments sit in its content. OpenCode 2 adds one content
    /// item per text, reasoning or tool-input start, in the order they start, and numbers
    /// text and reasoning fragments each from 0 within the reply. A stored row's parts are
    /// its content items by position, so a fragment's part is the position of the item its
    /// start added.
    #[derive(Default)]
    pub(super) struct Reply {
        next: u32,
        text: HashMap<u64, u32>,
        reasoning: HashMap<u64, u32>,
    }

    /// The live frames `event` makes, given the replies whose start this stream saw. A
    /// reply whose step started before the stream connected has no known positions, so
    /// its text isn't streamed: readers get it once it's stored.
    pub(super) fn frames(replies: &mut HashMap<String, Reply>, event: &Value) -> Vec<Value> {
        let data = &event["data"];
        let Some(mid) = data["assistantMessageID"].as_str() else {
            return Vec::new();
        };
        let ordinal = data["ordinal"].as_u64();
        match event["type"].as_str().unwrap_or_default() {
            "session.step.started" => {
                replies.insert(mid.to_owned(), Reply::default());
                vec![json!({"kind": "control", "role": "assistant",
                    "event": {"type": "message_started", "mid": mid, "unless_stored": true}})]
            }
            kind @ ("session.text.started" | "session.reasoning.started") => {
                if let (Some(reply), Some(ordinal)) = (replies.get_mut(mid), ordinal) {
                    let at = reply.next;
                    reply.next += 1;
                    let fragments = if kind == "session.text.started" {
                        &mut reply.text
                    } else {
                        &mut reply.reasoning
                    };
                    fragments.insert(ordinal, at);
                }
                Vec::new()
            }
            "session.tool.input.started" => {
                if let Some(reply) = replies.get_mut(mid) {
                    reply.next += 1;
                }
                Vec::new()
            }
            kind @ ("session.text.delta" | "session.reasoning.delta") => {
                let text = kind == "session.text.delta";
                let part = replies.get(mid).zip(ordinal).and_then(|(reply, ordinal)| {
                    if text { &reply.text } else { &reply.reasoning }
                        .get(&ordinal)
                        .copied()
                });
                match (part, data["delta"].as_str()) {
                    (Some(part), Some(delta)) => vec![json!({"kind": "display", "event": {
                        "type": if text { "text_delta" } else { "reasoning_delta" },
                        "mid": mid, "part": part.to_string(), "delta": delta}})],
                    _ => Vec::new(),
                }
            }
            // OpenCode 2 replaced the reply's content outright: positions no longer hold.
            "session.message.content.updated" => {
                replies.remove(mid);
                Vec::new()
            }
            _ => Vec::new(),
        }
    }

    /// Turn `native`'s events into live frames and hand them to the runner in order, as
    /// many at once as have arrived.
    pub(super) async fn follow(
        driver: Weak<Driver>,
        native: String,
        mut events: tokio::sync::mpsc::UnboundedReceiver<Value>,
    ) {
        let mut replies: HashMap<String, Reply> = HashMap::new();
        while let Some(event) = events.recv().await {
            let mut batch = frames(&mut replies, &event);
            while let Ok(event) = events.try_recv() {
                batch.extend(frames(&mut replies, &event));
            }
            if batch.is_empty() {
                continue;
            }
            let Some(driver) = driver.upgrade() else {
                return;
            };
            let (Some(runner), Some((_, reference))) =
                (driver.runner.upgrade(), driver.host.hosted(&native))
            else {
                continue;
            };
            drop(driver);
            let batch = crate::bridge::shim_v4::EventBatch { batch, gap: false };
            if let Err(error) = runner.ingest_events(&reference, batch).await {
                tracing::debug!(target: "opencode2", session = %native, error, "live frames were not taken");
            }
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        fn event(kind: &str, data: Value) -> Value {
            json!({"type": kind, "data": data})
        }

        /// A fragment's part is the position of the content item its start added, counted
        /// across text, reasoning and tool inputs, while fragments number per kind.
        #[test]
        fn a_fragment_streams_under_its_content_position() {
            let mut replies = HashMap::new();
            let at = |ordinal| json!({"assistantMessageID": "msg_a", "ordinal": ordinal});
            let started = frames(
                &mut replies,
                &event(
                    "session.step.started",
                    json!({"assistantMessageID": "msg_a"}),
                ),
            );
            assert_eq!(
                started[0]["event"],
                json!({"type": "message_started", "mid": "msg_a", "unless_stored": true})
            );
            frames(&mut replies, &event("session.reasoning.started", at(0)));
            frames(
                &mut replies,
                &event(
                    "session.tool.input.started",
                    json!({"assistantMessageID": "msg_a", "id": "call_1"}),
                ),
            );
            frames(&mut replies, &event("session.text.started", at(0)));
            let mut delta = at(0);
            delta["delta"] = json!("Hel");
            let text = frames(&mut replies, &event("session.text.delta", delta.clone()));
            assert_eq!(
                text[0]["event"],
                json!({"type": "text_delta", "mid": "msg_a", "part": "2", "delta": "Hel"})
            );
            let reasoning = frames(&mut replies, &event("session.reasoning.delta", delta));
            assert_eq!(reasoning[0]["event"]["part"], "0");
            assert_eq!(reasoning[0]["event"]["type"], "reasoning_delta");
        }

        /// A reply whose start the stream didn't see, or whose content OpenCode replaced,
        /// streams nothing: its position is unknown.
        #[test]
        fn a_reply_without_known_positions_streams_nothing() {
            let mut replies = HashMap::new();
            let delta = json!({"assistantMessageID": "msg_b", "ordinal": 0, "delta": "x"});
            assert!(frames(&mut replies, &event("session.text.delta", delta.clone())).is_empty());
            frames(
                &mut replies,
                &event(
                    "session.step.started",
                    json!({"assistantMessageID": "msg_b"}),
                ),
            );
            frames(
                &mut replies,
                &event(
                    "session.text.started",
                    json!({"assistantMessageID": "msg_b", "ordinal": 0}),
                ),
            );
            frames(
                &mut replies,
                &event(
                    "session.message.content.updated",
                    json!({"assistantMessageID": "msg_b"}),
                ),
            );
            assert!(frames(&mut replies, &event("session.text.delta", delta)).is_empty());
        }
    }
}

/// A hash of a row's contents, to tell whether a row was already handed over as it is.
fn row_hash(row: &Value) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    row.to_string().hash(&mut hasher);
    hasher.finish()
}
