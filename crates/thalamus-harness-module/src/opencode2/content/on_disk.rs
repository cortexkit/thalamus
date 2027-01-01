//! The messages of a server's chats, read from its database. The server is one process that runs
//! the turns of all its chats, so a page asked of it waits for them.
use crate::runner::person_store::{Error, OpenCodeChat, OpenCodeStore, RawMessage, PAGE_SIZE};
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex, OnceLock,
    },
    time::{Duration, Instant},
};

/// How many connections the reads of one server share. A connection serves one page at a time.
const CONNECTIONS: usize = 4;
/// After a database couldn't be opened or read, its server is asked for this long before the
/// next try: what is wrong rarely passes at once, and every page would pay for a try.
const AGAIN: Duration = Duration::from_secs(60);

#[derive(Default)]
struct Database {
    connections: [Mutex<Option<OpenCodeStore>>; CONNECTIONS],
    next: AtomicUsize,
    failed: Mutex<Option<Instant>>,
}

fn database(server: &str) -> Arc<Database> {
    static DATABASES: OnceLock<Mutex<HashMap<String, Arc<Database>>>> = OnceLock::new();
    DATABASES
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .entry(server.to_owned())
        .or_default()
        .clone()
}

/// What the database of `server` holds of `mids`. A message that isn't there, that has a shape
/// this build can't read, or whose picture can't be read, is left out.
pub(in crate::opencode2) fn messages(
    server: &str,
    session: &str,
    mids: &[&str],
) -> HashMap<String, Value> {
    let parsed = |row: RawMessage| parsed(&row).map(|message| (row.id, message));
    let rows = rows(server, session, mids).into_iter();
    rows.filter_map(parsed).collect()
}

/// As [`messages`], each as the JSON text that the server would answer, byte for byte: decoding
/// sorts an object's keys, and a tool call's input goes to the model in the order it was made in.
pub(crate) fn texts(server: &str, session: &str, mids: &[&str]) -> HashMap<String, String> {
    let rows = rows(server, session, mids).into_iter();
    rows.filter_map(|row| Some((row.id, row.json.ok()?)))
        .collect()
}

fn rows(server: &str, session: &str, mids: &[&str]) -> Vec<RawMessage> {
    if mids.is_empty() {
        return Vec::new();
    }
    let found = with_chat(server, session, |chat| {
        let mut found = Vec::with_capacity(mids.len());
        for mids in mids.chunks(PAGE_SIZE) {
            match chat.raw_messages(mids) {
                Err(error) if error.concerns_one_message() => found.extend(one_by_one(chat, mids)?),
                rows => found.extend(rows?),
            }
        }
        Ok(found)
    });
    found.unwrap_or_default()
}

/// The `limit` messages before message `before` (the newest ones without it), newest first, as
/// their server lists them: with the cursor for the messages before those, and their size in
/// bytes. A reply that is being written lacks the words that only the server has yet. `None` when
/// the server has to be asked: the page is empty or larger than `bytes`, or one of its messages
/// can't be read here.
pub(in crate::opencode2) fn page_before(
    server: &str,
    session: &str,
    before: Option<&str>,
    limit: usize,
    bytes: usize,
) -> Option<(Vec<Value>, Value, usize)> {
    let rows = with_chat(server, session, |chat| {
        match chat.messages_before(before, limit) {
            Err(error) if error.concerns_one_message() => Ok(Vec::new()),
            rows => rows,
        }
    })?;
    let size = |row: &RawMessage| row.json.as_ref().map_or(0, String::len);
    let size: usize = rows.iter().map(size).sum();
    let oldest = &rows.last()?.id;
    // A shorter page ends with the chat's first message.
    let next = (rows.len() == limit).then(|| super::super::fetch_budget::before(oldest));
    if size > bytes {
        return None;
    }
    let rows: Option<Vec<Value>> = rows.iter().map(parsed).collect();
    Some((rows?, json!({ "next": next }), size))
}

fn parsed(row: &RawMessage) -> Option<Value> {
    serde_json::from_str(row.json.as_ref().ok()?).ok()
}

/// What `read` finds in the chat `session`, or nothing when the database of `server` can't be read.
fn with_chat<T>(
    server: &str,
    session: &str,
    read: impl FnOnce(&OpenCodeChat) -> Result<T, Error>,
) -> Option<T> {
    let database = database(server);
    let failed = || database.failed.lock().unwrap_or_else(|p| p.into_inner());
    if failed().is_some_and(|at| at.elapsed() < AGAIN) {
        return None;
    }
    let turn = database.next.fetch_add(1, Ordering::Relaxed) % CONNECTIONS;
    let connection = &database.connections[turn];
    let found = opened(connection, server).and_then(|store| {
        read(&store.chat(session)).inspect_err(|_| {
            // A restored or replaced database has another file.
            *connection.lock().unwrap_or_else(|p| p.into_inner()) = None;
        })
    });
    match found {
        Ok(found) => Some(found),
        Err(error) => {
            *failed() = Some(Instant::now());
            tracing::warn!(target: "opencode2", %error, server,
                "messages can't be read from OpenCode's database; its server is asked for them");
            None
        }
    }
}

fn opened(connection: &Mutex<Option<OpenCodeStore>>, server: &str) -> Result<OpenCodeStore, Error> {
    let mut connection = connection.lock().unwrap_or_else(|p| p.into_inner());
    if let Some(store) = &*connection {
        return Ok(store.clone());
    }
    let store = OpenCodeStore::open(&crate::opencode2::stored_media::database(server))?;
    Ok(connection.insert(store).clone())
}

/// Those of `mids` that can be read. An imported chat or a newer OpenCode can have a message of
/// another shape, and it must not keep the others on its page from being read.
fn one_by_one(chat: &OpenCodeChat, mids: &[&str]) -> Result<Vec<RawMessage>, Error> {
    let mut rows = Vec::with_capacity(mids.len());
    for mid in mids {
        match chat.raw_messages(&[mid]) {
            Ok(found) => rows.extend(found),
            Err(error) if error.concerns_one_message() => {}
            Err(error) => return Err(error),
        }
    }
    Ok(rows)
}
