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
pub const HANDSHAKE: &str = "/bridge/v3/shim/handshake";
pub const STEP: &str = "/bridge/v3/shim/step";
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

/// Supplies the view a session's next model request should see. The version changes
/// whenever the edits change; the shim re-applies its cached edits while it stays the same.
pub trait ViewSource: Send + Sync {
    fn current(&self, session: &str) -> View;
}

/// The largest integer a JavaScript number holds exactly (`Number.MAX_SAFE_INTEGER`).
const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;

/// Limits sent with a model-step reply: the output-token cap the plugin sets in
/// `chat.params`, and whether the step is the run's last allowed one, whose tool calls
/// the plugin blocks before they execute.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StepLimits {
    pub max_output_tokens: Option<u64>,
    pub final_step: bool,
}

impl StepLimits {
    fn to_json(self) -> Option<Value> {
        if self == Self::default() {
            return None;
        }
        let mut limits = json!({});
        if let Some(cap) = self.max_output_tokens {
            // The plugin reads numbers as JavaScript doubles and refuses a cap that is
            // not a safe integer. Any cap above 2^53 - 1 is far above every model's own
            // output maximum, so it is sent as that largest safe integer: the effective
            // cap (the smaller of the two) is the same.
            limits["max_output_tokens"] = json!(cap.min(MAX_SAFE_INTEGER));
        }
        if self.final_step {
            limits["final_step"] = json!(true);
        }
        Some(limits)
    }
}

/// The model-step boundary of a runner-managed session: the runner applies the newest
/// acceptable view, may hold the step at the context ceiling, and returns the edits the
/// shim applies. An `Err` names why the step must not be sent.
#[async_trait::async_trait]
pub trait StepHook: Send + Sync {
    /// The run limits for the model step about to be sent, checked before the view. An
    /// `Err` names why the step must not be sent (a run past its step limit).
    async fn run_limits(&self, _session_ref: &str) -> Result<StepLimits, &'static str> {
        Ok(StepLimits::default())
    }
    /// Whether [`StepHook::run_limits`] answers the runner's real limits. A hook that
    /// keeps the default answers none, so a session with limits must not run on it.
    fn enforces_run_limits(&self) -> bool {
        false
    }
    /// IDs of every input message in this model request, including unfinished trailing messages.
    async fn step(&self, session_ref: &str, message_ids: &[String]) -> Result<View, &'static str>;
    /// Record a local refusal that arrived from the host shim without ingesting its messages.
    async fn refuse_step(
        &self,
        _session_ref: &str,
        reason: &'static str,
    ) -> Result<(), &'static str> {
        Err(reason)
    }
    /// The model's context window and output limit, as OpenCode's system hook saw them.
    fn limits(&self, session_ref: &str, window: Option<u64>, output: Option<u64>);
    /// How long the shim may wait for one model step, ceiling hold included.
    fn budget_ms(&self, session_ref: &str) -> u64;
}

/// The default view: the host's messages unchanged.
pub struct IdentityView;

impl ViewSource for IdentityView {
    fn current(&self, _session: &str) -> View {
        (0, Arc::new(Vec::new()))
    }
}

/// A test hook: returns whatever view was last set for a session, else the identity view.
#[derive(Default)]
pub struct FixedViews(Mutex<BTreeMap<String, View>>);

impl FixedViews {
    pub fn set(&self, session: &str, version: u64, edits: Vec<Edit>) {
        self.0
            .lock()
            .expect("fixed views")
            .insert(session.to_owned(), (version, Arc::new(edits)));
    }
}

impl ViewSource for FixedViews {
    fn current(&self, session: &str) -> View {
        self.0
            .lock()
            .expect("fixed views")
            .get(session)
            .cloned()
            .unwrap_or_else(|| IdentityView.current(session))
    }
}

/// The newest acknowledged message of a session. `seq` is 0 and the identity fields
/// are empty before anything has been ingested.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Cursor {
    pub seq: i64,
    pub mid: Option<String>,
    pub digest: Option<String>,
}

/// One completed message as the plugin sent it.
pub struct Ingest {
    pub mid: String,
    pub digest: String,
    pub body: String,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Ingested {
    /// The messages and the new cursor have committed.
    Advanced(Cursor),
    /// The plugin's base is not the stored cursor; nothing was written.
    Mismatch(Cursor),
}

pub struct Journal {
    store: Arc<SqliteStore>,
}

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

impl Journal {
    pub fn open(store: Arc<SqliteStore>) -> Result<Self, Error> {
        if store.migrate(NAMESPACE, MIGRATIONS)?.store_ahead() {
            return Err("harness_shim_schema_ahead".into());
        }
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
    /// stored history first. The base check, the inserts and the cursor update share one
    /// transaction, so the cursor never names a message that is not durable.
    pub fn ingest(
        &self,
        session: &str,
        reset: bool,
        base: (Option<&str>, Option<&str>),
        messages: &[Ingest],
    ) -> Result<Ingested, Error> {
        Ok(self.ingest_step(session, reset, base, messages, false)?.0)
    }

    /// Capture the journaled, finished-message IDs in the same transaction as the
    /// ingest result. The STEP handler adds IDs from its pending-message payload;
    /// a later upload cannot change this request's captured prefix.
    fn ingest_step(
        &self,
        session: &str,
        reset: bool,
        base: (Option<&str>, Option<&str>),
        messages: &[Ingest],
        last: bool,
    ) -> Result<(Ingested, Vec<String>), Error> {
        let committed = self.store.with_conn_fenced(|tx| {
            let mut cursor = read_cursor(tx, session)?;
            if reset {
                tx.execute("DELETE FROM harness_shim_message WHERE session=?1", [session])?;
                tx.execute("DELETE FROM harness_shim_cursor WHERE session=?1", [session])?;
                cursor = Cursor::default();
            } else if (cursor.mid.as_deref(), cursor.digest.as_deref()) != base {
                return Ok((Ingested::Mismatch(cursor), Vec::new()));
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
            let message_ids = if last {
                let mut query = tx.prepare("SELECT mid FROM harness_shim_message WHERE session=?1 ORDER BY seq")?;
                let rows = query.query_map([session], |row| row.get(0))?;
                rows.collect::<rusqlite::Result<Vec<String>>>()?
            } else {
                Vec::new()
            };
            Ok((Ingested::Advanced(cursor), message_ids))
        })?;
        Ok(committed)
    }
}

/// The shim's share of the bridge: the store its journal lives in and the view source.
/// The journal's namespace is migrated on the first shim request, so a store whose
/// sessions are never runner-managed never gains it.
pub(crate) struct Shim {
    store: Option<Arc<SqliteStore>>,
    journal: Mutex<Option<Arc<Journal>>>,
    views: std::sync::RwLock<Arc<dyn ViewSource>>,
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
            journal: Mutex::new(None),
            views: std::sync::RwLock::new(Arc::new(IdentityView)),
            steps: std::sync::RwLock::new(None),
            system_store: Mutex::new(None),
        }
    }

    pub(crate) fn set_views(&self, views: Arc<dyn ViewSource>) {
        *self.views.write().expect("shim views") = views;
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

    fn views(&self) -> Arc<dyn ViewSource> {
        self.views.read().expect("shim views").clone()
    }

    fn journal(&self) -> Result<Arc<Journal>, Error> {
        let mut journal = self.journal.lock().map_err(|_| "shim journal poisoned")?;
        if let Some(journal) = journal.as_ref() {
            return Ok(journal.clone());
        }
        let opened = Arc::new(Journal::open(
            self.store.clone().ok_or("shim_store_unavailable")?,
        )?);
        *journal = Some(opened.clone());
        Ok(opened)
    }
}

fn digest(value: &Value) -> bool {
    value
        .as_str()
        .is_some_and(|d| d.len() == 64 && d.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')))
}

fn cursor_json(cursor: &Cursor, view_version: u64) -> Value {
    json!({"last_mid":cursor.mid,"last_digest":cursor.digest,"view_version":view_version})
}

/// Validates the step's message list: each entry names a message by its own
/// `info.id` and carries the plugin's digest of it.
fn messages(value: &Value) -> Option<Vec<Ingest>> {
    value
        .as_array()?
        .iter()
        .map(|entry| {
            let message = &entry["message"];
            (valid_id(&entry["id"])
                && digest(&entry["digest"])
                && message.is_object()
                && message["info"]["id"] == entry["id"])
                .then(|| Ingest {
                    mid: entry["id"].as_str().expect("validated id").to_owned(),
                    digest: entry["digest"]
                        .as_str()
                        .expect("validated digest")
                        .to_owned(),
                    body: message.to_string(),
                })
        })
        .collect()
}

fn base(value: &Value) -> Option<(Option<String>, Option<String>)> {
    let mid = &value["last_mid"];
    let hash = &value["last_digest"];
    match (mid.is_null(), hash.is_null()) {
        (true, true) => Some((None, None)),
        (false, false) if valid_id(mid) && digest(hash) => Some((
            mid.as_str().map(str::to_owned),
            hash.as_str().map(str::to_owned),
        )),
        _ => None,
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
    let Ok(journal) = shim.journal() else {
        return unavailable();
    };
    let mut reply = json!({"protocol_version":PROTOCOL_VERSION,"request_id":value["request_id"]});
    match path {
        HANDSHAKE => {
            let key = session.clone();
            let Ok(Ok(cursor)) = tokio::task::spawn_blocking(move || journal.cursor(&key)).await
            else {
                return unavailable();
            };
            let (version, _) = shim.views().current(&session);
            reply["cursor"] = cursor_json(&cursor, version);
            reply["max_body_bytes"] = json!(MAX_BODY_BYTES);
            if let (Some(steps), Some(session_ref)) = (shim.steps(), session_ref.as_deref()) {
                reply["step_budget_ms"] = json!(steps.budget_ms(session_ref));
            }
        }
        STEP => {
            let refusal = match value.get("refusal") {
                None => None,
                Some(refusal)
                    if refusal["reason"] == "runner_view_unavailable"
                        && refusal["detail"] == "host_compaction_enabled" =>
                {
                    Some("host_compaction_enabled")
                }
                Some(_) => return invalid(),
            };
            let (Some(entries), Some((mid, hash)), Some(reset), Some(last)) = (
                messages(&value["messages"]),
                base(&value["base"]),
                value["reset"].as_bool(),
                value["final"].as_bool(),
            ) else {
                return invalid();
            };
            let cached = &value["view_version"];
            if (reset && mid.is_some())
                || !(cached.is_null() || cached.is_u64())
                || !value["pending"]
                    .as_array()
                    .is_some_and(|pending| pending.iter().all(Value::is_object))
            {
                return invalid();
            }
            if refusal.is_some()
                && (!last
                    || reset
                    || !entries.is_empty()
                    || !value["pending"]
                        .as_array()
                        .is_some_and(|pending| pending.is_empty()))
            {
                return invalid();
            }
            if let Some(reason) = refusal {
                let (Some(steps), Some(session_ref)) = (shim.steps(), session_ref.as_deref())
                else {
                    return unavailable();
                };
                if let Err(cause) = steps.refuse_step(session_ref, reason).await {
                    return response(
                        StatusCode::SERVICE_UNAVAILABLE,
                        json!({"error":"shim_unavailable","reason":cause}),
                    );
                }
                let key = session.clone();
                let Ok(Ok(cursor)) =
                    tokio::task::spawn_blocking(move || journal.cursor(&key)).await
                else {
                    return unavailable();
                };
                let (version, edits) = shim.views().current(&session);
                reply["accepted"] = json!(true);
                reply["cursor"] = cursor_json(&cursor, version);
                reply["view"] = if value["view_version"].as_u64() == Some(version) {
                    json!({"view_version":version})
                } else {
                    json!({"view_version":version,"edits":edits.as_slice()})
                };
                reply["refusal"] = json!({"reason":"runner_view_unavailable","detail":reason});
                return response(StatusCode::OK, reply);
            }
            let key = session.clone();
            let ingested = tokio::task::spawn_blocking(move || {
                journal.ingest_step(
                    &key,
                    reset,
                    (mid.as_deref(), hash.as_deref()),
                    &entries,
                    last,
                )
            })
            .await;
            let Ok(Ok((ingested, mut message_ids))) = ingested else {
                return unavailable();
            };
            let mut limits = StepLimits::default();
            message_ids.extend(
                value["pending"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|m| m["info"]["id"].as_str().map(str::to_owned)),
            );
            let step = match (shim.steps(), session_ref.as_deref()) {
                (Some(steps), Some(session_ref)) if last => {
                    if matches!(ingested, Ingested::Mismatch(_)) {
                        None
                    } else {
                        let stepped = match steps.run_limits(session_ref).await {
                            Ok(found) => {
                                limits = found;
                                steps.step(session_ref, &message_ids).await
                            }
                            Err(reason) => Err(reason),
                        };
                        match stepped {
                            Ok(view) => Some(view),
                            Err(reason) => {
                                return response(
                                    StatusCode::SERVICE_UNAVAILABLE,
                                    json!({"error":"shim_unavailable","reason":reason}),
                                )
                            }
                        }
                    }
                }
                _ => None,
            };
            let (version, edits) = step.unwrap_or_else(|| shim.views().current(&session));
            match ingested {
                Ingested::Mismatch(cursor) => {
                    reply["accepted"] = json!(false);
                    reply["reason"] = json!("cursor_mismatch");
                    reply["cursor"] = cursor_json(&cursor, version);
                }
                Ingested::Advanced(cursor) => {
                    reply["accepted"] = json!(true);
                    reply["cursor"] = cursor_json(&cursor, version);
                    if last {
                        // Unchanged edits are not resent: the shim re-applies its cache.
                        reply["view"] = if cached.as_u64() == Some(version) {
                            json!({"view_version":version})
                        } else {
                            json!({"view_version":version,"edits":edits.as_slice()})
                        };
                        if let Some(limits) = limits.to_json() {
                            reply["limits"] = limits;
                        }
                    }
                }
            }
        }
        _ => return response(StatusCode::NOT_FOUND, json!({"error":"unknown_route"})),
    }
    response(StatusCode::OK, reply)
}

#[cfg(test)]
mod tests;
