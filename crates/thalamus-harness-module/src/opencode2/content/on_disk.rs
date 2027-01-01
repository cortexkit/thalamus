//! The messages of a server's chats, read from its database. The server is one process that runs
//! the turns of all its chats, so a page asked of it waits for them.
use crate::runner::person_store::{Error, OpenCodeChat, OpenCodeStore, RawMessage, PAGE_SIZE};
use serde_json::Value;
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
pub(super) fn messages(server: &str, session: &str, mids: &[&str]) -> HashMap<String, Value> {
    let database = database(server);
    let failed = || database.failed.lock().unwrap_or_else(|p| p.into_inner());
    if mids.is_empty() || failed().is_some_and(|at| at.elapsed() < AGAIN) {
        return HashMap::new();
    }
    let turn = database.next.fetch_add(1, Ordering::Relaxed) % CONNECTIONS;
    match read(&database.connections[turn], server, session, mids) {
        Ok(found) => found,
        Err(error) => {
            *failed() = Some(Instant::now());
            tracing::warn!(target: "opencode2", %error, server,
                "messages can't be read from OpenCode's database; its server is asked for them");
            HashMap::new()
        }
    }
}

fn read(
    connection: &Mutex<Option<OpenCodeStore>>,
    server: &str,
    session: &str,
    mids: &[&str],
) -> Result<HashMap<String, Value>, Error> {
    let store = {
        let mut connection = connection.lock().unwrap_or_else(|p| p.into_inner());
        match &*connection {
            Some(store) => store.clone(),
            None => connection
                .insert(OpenCodeStore::open(
                    &crate::opencode2::stored_media::database(server),
                )?)
                .clone(),
        }
    };
    let chat = store.chat(session);
    let mut found = HashMap::with_capacity(mids.len());
    for mids in mids.chunks(PAGE_SIZE) {
        let rows = match chat.raw_messages(mids) {
            Err(error) if error.concerns_one_message() => one_by_one(&chat, mids),
            rows => rows,
        };
        let rows = match rows {
            Ok(rows) => rows,
            Err(error) => {
                // A restored or replaced database has another file.
                *connection.lock().unwrap_or_else(|p| p.into_inner()) = None;
                return Err(error);
            }
        };
        for row in rows {
            let message = row
                .json
                .ok()
                .and_then(|json| serde_json::from_str(&json).ok());
            if let Some(message) = message {
                found.insert(row.id, message);
            }
        }
    }
    Ok(found)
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
