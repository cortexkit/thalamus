//! Brings each hosted session's finished messages into the runner. The server's event
//! stream says when a session changed; the driver then reads the session's newest messages
//! through the API until it reaches one the runner already stored, and hands the new ones
//! to the runner, oldest first, in batches. A message is handed over only
//! once it is finished, so an assistant message still being written waits for the next
//! pass. Events missed while the stream was down are covered by a pass over every session
//! when it reconnects.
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
const BATCH: usize = 500;
/// How soon a session still running is looked at again.
const BUSY_RECHECK: std::time::Duration = std::time::Duration::from_millis(500);

pub struct Driver {
    host: Arc<Opencode2Host>,
    runner: Weak<Runner>,
    /// One wake-up per session; a wake-up while a pass runs makes exactly one more pass.
    wakes: Mutex<HashMap<String, Arc<Notify>>>,
    /// One pass at a time per session, whether a wake-up or a caller started it.
    passes: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
}

impl Driver {
    pub fn start(host: Arc<Opencode2Host>, runner: Weak<Runner>) -> Arc<Self> {
        let driver = Arc::new(Self {
            host,
            runner,
            wakes: Mutex::new(HashMap::new()),
            passes: Mutex::new(HashMap::new()),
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
                match driver.pass(&native).await {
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

    /// Bring `native`'s new finished messages in now, so what the runner stores is
    /// current before a caller counts on it.
    pub(crate) async fn bring_in(&self, native: &str) -> Result<(), crate::Error> {
        self.pass(native).await.map(|_| ())
    }

    /// Bring `native`'s new finished messages in. Answers whether the session is still
    /// running.
    async fn pass(&self, native: &str) -> Result<bool, crate::Error> {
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
        let mut fresh = Vec::new();
        let mut cursor: Option<String> = None;
        'pages: loop {
            let (rows, cursors) = client
                .messages(native, "desc", cursor.as_deref(), PAGE)
                .await
                .map_err(|error| error.to_string())?;
            for row in rows {
                let id = row["id"].as_str().ok_or("message without an id")?;
                if runner.message_stored(&reference, id)? {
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
        // A message the runner delivered names its delivery: its receipt lands before the
        // runner reads the message, so the run it belongs to knows its prompt arrived.
        for row in &fresh {
            let delivery =
                &row["metadata"][crate::runner::store::entry_codec::opencode2::DELIVERY_KEY];
            if let (Some(id), Some(mid)) = (delivery["delivery_id"].as_str(), row["id"].as_str()) {
                if let Err(error) = self.host.land(id, mid) {
                    tracing::warn!(target: "opencode2", session = %native, delivery = %id, %error, "a delivered message's receipt did not land");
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
                lineage: record.lineage.clone(),
                base: None,
                messages,
                steps: Vec::new(),
                refusal: None,
                resync: None,
            };
            runner.as_ref().batch(&reference, batch).await?;
            messages = rest;
        }
        // Each reply's output references, against the numbers its request showed.
        if !replies.is_empty() {
            runner
                .record_opencode2_output_refs(&reference, &replies)
                .await;
        }
        runner.host_reported(&reference).await;
        // A start held until its delivery was bound to its message can go out now.
        runner.settle_held_starts(&reference);
        // The session's compaction provider hears of what was written.
        if wrote {
            runner.compaction_wrote(&reference);
        }
        Ok(client.active(native).await.unwrap_or(false))
    }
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
                }
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
}
