//! Model-boundary endpoints for the OpenCode thin shim of a runner-managed session.
//!
//! The shim keeps no history logic of its own. On each model step it sends the module
//! only the messages it has not acknowledged yet, and applies the edits the module
//! returns to the host's message array. The module stores every acknowledged message
//! and the cursor that names the newest one, both in the `harness_shim` namespace, so a
//! restarted plugin or module resumes from the same point.
//!
//! The cursor and the messages it names are written in one fenced transaction: a
//! reply that reports a cursor is sent only after that transaction has committed.
use super::*;
use cortexkit_store::{Migration, SqliteStore};
#[cfg(test)]
use rusqlite::OptionalExtension;
use serde::{Deserialize, Serialize};

pub const NAMESPACE: &str = "harness_shim";
pub const MIGRATION_VERSION: u32 = 1;
pub const MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("shim/schema.sql"),
}];
/// Shim requests and replies carry this `protocol_version`, separate from the v2 bridge.
pub const PROTOCOL_VERSION: u64 = 3;
pub const SYSTEM: &str = "/bridge/v3/shim/system";
/// The largest request body the bridge reads. The handshake reports it so the plugin
/// can split a full resync into pages that each fit.
pub const MAX_BODY_BYTES: usize = LIMIT;

/// Which string of a part a text edit changes: a text or reasoning part's `text`, or a
/// tool part's result text: `state.output`, or for a failed call the string OpenCode
/// sends as its result (`state.metadata.output` after an interruption, else
/// `state.error`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Field {
    #[default]
    Text,
    Output,
}

/// One change the shim applies to the host's message array. Ranges use session-wide,
/// half-open ordinals; part edits and recovery suppressions use native message ids.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Edit {
    Insert {
        anchor_mid: String,
        position: InsertPosition,
        messages: Vec<Value>,
    },
    /// Removes messages whose ordinals are in `from..to`.
    Drop { from: u64, to: u64 },
    /// Replaces that range with the given messages, for example a summary head.
    Replace {
        from: u64,
        to: u64,
        messages: Vec<Value>,
    },
    /// Hides a crash-suppressed host message that was never assigned an ordinal.
    RemoveMessage { mid: String },
    Prepend {
        mid: String,
        part: u32,
        text: String,
        #[serde(default)]
        field: Field,
    },
    Append {
        mid: String,
        part: u32,
        text: String,
        #[serde(default)]
        field: Field,
    },
    ReplaceText {
        mid: String,
        part: u32,
        text: String,
        #[serde(default)]
        field: Field,
    },
    /// Removes one part, such as a signed reasoning block.
    RemovePart { mid: String, part: u32 },
    /// Replaces the entire host part, including non-text fields such as tool state.
    ReplacePart {
        mid: String,
        part: u32,
        value: Value,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InsertPosition {
    Before,
    After,
}

/// A view: its version and its edits.
pub type View = (u64, Arc<Vec<Edit>>);

/// The model-step boundary of a runner-managed session: the runner applies the newest
/// acceptable view, may hold the step at the context ceiling, and returns the edits the
/// shim applies. An `Err` names why the step must not be sent.
#[async_trait::async_trait]
pub trait StepHook: Send + Sync {
    /// Whether the hook is the runner's own, which enforces the session's run limits
    /// (the output cap and the step limit). A hook that keeps the default doesn't, so a
    /// session with limits must not run on it.
    fn enforces_run_limits(&self) -> bool {
        false
    }
    /// The only model-input wait: a context-ceiling hold.
    async fn hold(&self, session_ref: &str) -> Result<View, &'static str>;
    /// The model's context window and output limit, as OpenCode's system hook saw them.
    fn limits(&self, session_ref: &str, window: Option<u64>, output: Option<u64>);
}

/// The newest acknowledged message of a session. `seq` is 0 and the identity fields
/// are empty before anything has been ingested.
#[cfg(test)]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Cursor {
    pub seq: i64,
    pub mid: Option<String>,
    pub digest: Option<String>,
}

/// One completed message as the plugin sent it.
#[cfg(test)]
pub struct Ingest {
    pub mid: String,
    pub digest: String,
    pub body: String,
}

#[cfg(test)]
#[derive(Debug, PartialEq, Eq)]
pub enum Ingested {
    /// The messages and the new cursor have committed.
    Advanced(Cursor),
    /// The plugin's base is not the stored cursor; nothing was written.
    Mismatch(Cursor),
}

/// Migrates the v3 journal namespace (`harness_shim`). Earlier builds stored each
/// finished message the plugin uploaded there; nothing writes it any more. The namespace
/// stays so the rows those builds wrote are still erased by retention, and so a rollback
/// to such a build still opens the store.
pub fn migrate(store: &SqliteStore) -> Result<(), Error> {
    if store.migrate(NAMESPACE, MIGRATIONS)?.store_ahead() {
        return Err("harness_shim_schema_ahead".into());
    }
    Ok(())
}

/// The v3 journal's rows, which tests seed to prove retention still erases them.
#[cfg(test)]
pub struct Journal {
    store: Arc<SqliteStore>,
}

#[cfg(test)]
fn write_cursor(
    conn: &rusqlite::Connection,
    session: &str,
    cursor: &Cursor,
) -> rusqlite::Result<usize> {
    conn.execute(
        "INSERT INTO harness_shim_cursor(session,last_seq,last_mid,last_digest) VALUES (?1,?2,?3,?4)
         ON CONFLICT(session) DO UPDATE SET last_seq=excluded.last_seq,last_mid=excluded.last_mid,last_digest=excluded.last_digest",
        rusqlite::params![session, cursor.seq, cursor.mid, cursor.digest],
    )
}

#[cfg(test)]
fn read_cursor(conn: &rusqlite::Connection, session: &str) -> rusqlite::Result<Cursor> {
    Ok(conn
        .query_row(
            "SELECT last_seq,last_mid,last_digest FROM harness_shim_cursor WHERE session=?1",
            [session],
            |row| {
                Ok(Cursor {
                    seq: row.get(0)?,
                    mid: Some(row.get(1)?),
                    digest: Some(row.get(2)?),
                })
            },
        )
        .optional()?
        .unwrap_or_default())
}

#[cfg(test)]
impl Journal {
    pub fn open(store: Arc<SqliteStore>) -> Result<Self, Error> {
        migrate(&store)?;
        Ok(Self { store })
    }

    pub fn cursor(&self, session: &str) -> Result<Cursor, Error> {
        Ok(self.store.with_conn(|conn| read_cursor(conn, session))?)
    }

    /// Every stored message of a session in arrival order, as `(mid, body)`.
    pub fn history(&self, session: &str) -> Result<Vec<(String, String)>, Error> {
        Ok(self.store.with_conn(|conn| {
            let mut statement = conn.prepare(
                "SELECT mid,body FROM harness_shim_message WHERE session=?1 ORDER BY seq",
            )?;
            let rows = statement.query_map([session], |row| Ok((row.get(0)?, row.get(1)?)))?;
            rows.collect()
        })?)
    }

    /// Appends `messages` after `base`, or after nothing when `reset` discards the
    /// stored history first, as earlier builds did.
    pub fn ingest(
        &self,
        session: &str,
        reset: bool,
        base: (Option<&str>, Option<&str>),
        messages: &[Ingest],
    ) -> Result<Ingested, Error> {
        let committed = self.store.with_conn_fenced(|tx| {
            let mut cursor = read_cursor(tx, session)?;
            if reset {
                tx.execute("DELETE FROM harness_shim_message WHERE session=?1", [session])?;
                tx.execute("DELETE FROM harness_shim_cursor WHERE session=?1", [session])?;
                cursor = Cursor::default();
            } else if (cursor.mid.as_deref(), cursor.digest.as_deref()) != base {
                return Ok(Ingested::Mismatch(cursor));
            }
            let mut insert = tx.prepare_cached(
                "INSERT INTO harness_shim_message(session,seq,mid,digest,body) VALUES (?1,?2,?3,?4,?5)",
            )?;
            for message in messages {
                cursor.seq += 1;
                insert.execute(rusqlite::params![
                    session,
                    cursor.seq,
                    message.mid,
                    message.digest,
                    message.body
                ])?;
                cursor.mid = Some(message.mid.clone());
                cursor.digest = Some(message.digest.clone());
            }
            if !messages.is_empty() {
                write_cursor(tx, session, &cursor)?;
            }
            Ok(Ingested::Advanced(cursor))
        })?;
        Ok(committed)
    }
}

/// The shim's share of the bridge: the store the system text is composed from, and the
/// runner's step hook.
pub(crate) struct Shim {
    store: Option<Arc<SqliteStore>>,
    steps: std::sync::RwLock<Option<Arc<dyn StepHook>>>,
    system_store: Mutex<Option<crate::runner::store::Store>>,
}

impl Shim {
    #[cfg(test)]
    pub(crate) fn reopen_system_store(&self) {
        *self.system_store.lock().unwrap() = None;
    }
    pub(crate) fn new(store: Option<Arc<SqliteStore>>) -> Self {
        Self {
            store,
            steps: std::sync::RwLock::new(None),
            system_store: Mutex::new(None),
        }
    }

    pub(crate) fn set_steps(&self, steps: Arc<dyn StepHook>) {
        *self.steps.write().expect("shim steps") = Some(steps);
    }

    fn steps(&self) -> Option<Arc<dyn StepHook>> {
        self.steps.read().expect("shim steps").clone()
    }

    /// Whether model steps go through a hook that enforces the runner's run limits.
    pub(crate) fn enforces_run_limits(&self) -> bool {
        self.steps()
            .is_some_and(|steps| steps.enforces_run_limits())
    }

    fn compose_system(
        &self,
        session_ref: &str,
        session: &str,
        model: &str,
        host: &str,
    ) -> Result<String, Error> {
        let mut store = self
            .system_store
            .lock()
            .map_err(|_| "system store poisoned")?;
        if store.is_none() {
            *store = Some(crate::runner::store::Store::open(
                self.store.clone().ok_or("system store unavailable")?,
            )?);
        }
        store.as_ref().expect("opened system store").compose_system(
            session_ref,
            session,
            model,
            host,
        )
    }
}

pub(super) async fn exchange(
    shim: &Arc<Shim>,
    launch: &Mutex<LaunchState>,
    path: &str,
    value: Value,
) -> Response<Full<Bytes>> {
    let invalid = || response(StatusCode::BAD_REQUEST, json!({"error":"invalid_request"}));
    if value["protocol_version"] != PROTOCOL_VERSION
        || !uuid(&value["request_id"])
        || !valid_id(&value["session_id"])
    {
        return invalid();
    }
    let session = value["session_id"]
        .as_str()
        .expect("validated session")
        .to_owned();
    let (session_ref, session_paths) = {
        let Ok(launch) = launch.lock() else {
            return response(
                StatusCode::SERVICE_UNAVAILABLE,
                json!({"error":"unavailable"}),
            );
        };
        if !launch.active
            || !launch.recorded
            || !launch.runner_managed
            || launch.session.as_deref() != Some(&session)
        {
            return response(StatusCode::UNAUTHORIZED, json!({"error":"not_admitted"}));
        }
        (
            launch.runner_session_ref.clone(),
            launch.session_paths.clone(),
        )
    };
    let unavailable = || {
        response(
            StatusCode::SERVICE_UNAVAILABLE,
            json!({"error":"shim_unavailable"}),
        )
    };
    if path == SYSTEM {
        let (Some(session_ref), Some(model), Some(host)) = (
            session_ref,
            value["model"].as_str(),
            value["host_system"].as_str(),
        ) else {
            return invalid();
        };
        if model.is_empty() || host.is_empty() {
            return invalid();
        }
        if let Some(steps) = shim.steps() {
            let limit = |name: &str| value["limits"][name].as_u64().filter(|n| *n > 0);
            steps.limits(&session_ref, limit("context"), limit("output"));
        }
        let model = model.to_owned();
        // OpenCode's text names the host's private session folder; the model is given the
        // plan's root instead, before the text can be frozen, so every later request
        // replays the same bytes.
        let host = match &session_paths {
            Some(paths) => paths.rewrite(host),
            None => host.to_owned(),
        };
        let shim = shim.clone();
        let composed = tokio::task::spawn_blocking(move || {
            shim.compose_system(&session_ref, &session, &model, &host)
        })
        .await;
        return match composed {
            Ok(Ok(system)) => response(
                StatusCode::OK,
                json!({"protocol_version":PROTOCOL_VERSION,"request_id":value["request_id"],"system":system}),
            ),
            _ => unavailable(),
        };
    }
    response(StatusCode::NOT_FOUND, json!({"error":"unknown_route"}))
}

#[cfg(test)]
mod tests;
