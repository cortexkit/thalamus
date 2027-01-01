//! What the conformance adapter does to the shared OpenCode 2 server directly, as a
//! person or OpenCode itself would: type a turn, write a message no send produced,
//! undo history, list the command menu. A holder-minted read-only grant is requested
//! once on the private test connection and cached in memory across module outages.
//! A session's OpenCode 2 id comes from the runner's session record.
use cortexkit_role_harness::HarnessError;
use cortexkit_role_llm_runner_conformance::{Reply, RunnerRoute};
use rusqlite::{Connection, OpenFlags, OptionalExtension};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};
use thalamus_harness_module::process_identity::ProcessIdentity;
use thalamus_harness_opencode::v2::Client;
use thalamus_holder::proxy::ProxyGrant;

use super::host::Host;

fn error(e: impl std::fmt::Display) -> HarnessError {
    HarnessError::new(e.to_string())
}

/// The harness the run's sessions are bound under (`KIT_HOST`, [`super::host::Host`]).
fn harness() -> &'static str {
    super::host::Host::selected().harness()
}
/// The session a kit session's route is bound to. The adopt cases start their sessions
/// the way a person's own OpenCode does, and the host-start cases start theirs with
/// `harness.host_start`, as does the retention adoption case. OpenCode requires
/// those native session IDs to start with `ses`. Name the route consistently even
/// before the case chooses whether to create the session by start or by send.
pub fn bound_name(session: &str) -> String {
    if [
        "cf-adopt-",
        "cf-host-start-",
        "cf-session-retention-",
        "cf-selected_turn_",
    ]
    .iter()
    .any(|prefix| session.starts_with(prefix))
    {
        format!("ses_{session}")
    } else {
        session.to_owned()
    }
}

pub fn session(root: &Path, name: &str) -> Result<Value, HarnessError> {
    session_for_ref(root, &session_ref(name)?)
}

fn session_for_ref(root: &Path, reference: &str) -> Result<Value, HarnessError> {
    let conn = Connection::open_with_flags(
        root.join("data/cortexkit/thalamus-harness/store.db"),
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .map_err(error)?;
    let record: String = conn
        .query_row(
            "SELECT record FROM harness_runner_session WHERE session_ref=?1",
            [reference],
            |r| r.get(0),
        )
        .map_err(error)?;
    serde_json::from_str(&record).map_err(error)
}

pub fn session_ref(name: &str) -> Result<String, HarnessError> {
    session_ref_for_host(name, Host::selected())
}

pub(super) fn session_ref_for_host(name: &str, host: Host) -> Result<String, HarnessError> {
    let name = bound_name(name);
    let binding = thalamus_harness_module::runner::Binding {
        identity: subc_protocol::BindIdentity::new(host.harness(), &name),
        principal: None,
        stamp: None,
        role_versions: None,
        neutral_roles: false,
        spend_keys_exhausted: false,
        person_app: false,
    };
    binding.session_ref().map_err(|r| error(r.message))
}

#[test]
fn retention_adopt_fixture_uses_native_style_binding() {
    assert_eq!(
        bound_name("cf-session-retention-23"),
        "ses_cf-session-retention-23"
    );
    assert_eq!(bound_name("cf-send-23"), "cf-send-23");
}

/// Every row the module's store holds for kit session `name`: the rows of each table
/// with a `session_ref` column whose value is the session's reference, in a fixed order.
/// Anything the runner writes for the session, such as its record, a send's reservation
/// or a transcript entry, changes these bytes. A store not yet created holds none.
pub fn session_rows(root: &Path, name: &str) -> Result<Vec<u8>, HarnessError> {
    let name = bound_name(name);
    let binding = thalamus_harness_module::runner::Binding {
        identity: subc_protocol::BindIdentity::new(harness(), &name),
        principal: None,
        stamp: None,
        role_versions: None,
        neutral_roles: false,
        spend_keys_exhausted: false,
        person_app: false,
    };
    let reference = binding.session_ref().map_err(|r| error(r.message))?;
    let path = root.join("data/cortexkit/thalamus-harness/store.db");
    if !path.exists() {
        return Ok(Vec::new());
    }
    let conn =
        Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).map_err(error)?;
    let tables: Vec<String> = conn
        .prepare(
            "SELECT m.name FROM sqlite_master m WHERE m.type = 'table' AND EXISTS \
             (SELECT 1 FROM pragma_table_info(m.name) c WHERE c.name = 'session_ref') ORDER BY m.name",
        )
        .and_then(|mut statement| {
            statement
                .query_map([], |row| row.get(0))?
                .collect::<Result<_, _>>()
        })
        .map_err(error)?;
    let mut out = Vec::new();
    for table in tables {
        let mut statement = conn
            .prepare(&format!(
                "SELECT * FROM \"{}\" WHERE session_ref = ?1",
                table.replace('"', "\"\"")
            ))
            .map_err(error)?;
        let columns = statement.column_count();
        let mut rows: Vec<String> = statement
            .query_map([&reference], |row| {
                (0..columns)
                    .map(|column| row.get_ref(column).map(|value| format!("{value:?}")))
                    .collect::<Result<Vec<_>, _>>()
                    .map(|values| values.join("\u{1f}"))
            })
            .and_then(|rows| rows.collect::<Result<_, _>>())
            .map_err(error)?;
        rows.sort();
        for row in rows {
            out.extend_from_slice(format!("{table}\u{1e}{row}\n").as_bytes());
        }
    }
    Ok(out)
}

/// Observe deletion in the private runner store, independently of its management replies.
pub(super) fn retention_deletion_finished(root: &Path, name: &str) -> Result<bool, HarnessError> {
    let reference = session_ref(name)?;
    let conn = Connection::open_with_flags(
        root.join("data/cortexkit/thalamus-harness/store.db"),
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .map_err(error)?;
    let tx = conn.unchecked_transaction().map_err(error)?;
    retention_deletion_in_snapshot(&tx, &reference).map_err(error)
}

fn retention_deletion_in_snapshot(conn: &Connection, reference: &str) -> rusqlite::Result<bool> {
    // Require the completion receipt of the current incarnation, not an old tombstone
    // under the same reference. The tombstone hides reads before cleanup completes.
    let complete: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM harness_runner_session s
            JOIN harness_runner_tombstone t USING(session_ref)
            JOIN harness_runner_cleanup c USING(session_ref, lineage)
            WHERE s.session_ref = ?1 AND t.lineage = json_extract(s.record, '$.lineage')
              AND json_extract(s.record, '$.expired_at') IS NOT NULL
              AND t.deleted = 1 AND c.compaction = 0 AND c.shim = 0 AND c.host = 0)",
        [reference],
        |row| row.get(0),
    )?;
    if !complete {
        return Ok(false);
    }

    // Check the transcript and derived stores themselves. A completion receipt would
    // not catch a deletion that omitted one of these projections.
    for table in [
        "harness_runner_entry",
        "harness_runner_entry_part",
        "harness_runner_entry_fact",
        "harness_runner_entry_media",
        "harness_runner_run",
        "harness_runner_run_summary",
        "harness_runner_window_view",
        "harness_runner_media",
        "harness_runner_output_ref_content",
        "runner_compaction_session",
        "runner_compaction_progress",
    ] {
        let remains: bool = conn.query_row(
            &format!("SELECT EXISTS(SELECT 1 FROM {table} WHERE session_ref = ?1)"),
            [reference],
            |row| row.get(0),
        )?;
        if remains {
            return Ok(false);
        }
    }

    // Send and ledger rows may remain as receipts, but may not retain the prompt text.
    conn.query_row(
        "SELECT NOT EXISTS(SELECT 1 FROM harness_runner_send WHERE session_ref = ?1
                           AND json_extract(record, '$.prompt') IS NOT NULL)
            AND NOT EXISTS(SELECT 1 FROM harness_delivery WHERE id >= ?2 AND id < ?3
                           AND COALESCE(json_extract(receipt, '$.request.text'), '') <> '')",
        rusqlite::params![
            reference,
            format!("llmr:{reference}:"),
            format!("llmr:{reference};")
        ],
        |row| row.get(0),
    )
}

#[test]
fn retention_deletion_checks_the_current_receipt_and_stored_content() {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE harness_runner_session(session_ref TEXT, record TEXT);
         CREATE TABLE harness_runner_tombstone(session_ref TEXT, lineage TEXT, deleted INTEGER);
         CREATE TABLE harness_runner_cleanup(session_ref TEXT, lineage TEXT, compaction INTEGER, shim INTEGER, host INTEGER);
         CREATE TABLE harness_runner_entry(session_ref TEXT);
         CREATE TABLE harness_runner_entry_part(session_ref TEXT);
         CREATE TABLE harness_runner_entry_fact(session_ref TEXT);
         CREATE TABLE harness_runner_entry_media(session_ref TEXT);
         CREATE TABLE harness_runner_run(session_ref TEXT);
         CREATE TABLE harness_runner_run_summary(session_ref TEXT);
         CREATE TABLE harness_runner_window_view(session_ref TEXT);
         CREATE TABLE harness_runner_media(session_ref TEXT);
         CREATE TABLE harness_runner_output_ref_content(session_ref TEXT);
         CREATE TABLE runner_compaction_session(session_ref TEXT);
         CREATE TABLE runner_compaction_progress(session_ref TEXT);
         CREATE TABLE harness_runner_send(session_ref TEXT, record TEXT);
         CREATE TABLE harness_delivery(id TEXT, receipt TEXT);
         INSERT INTO harness_runner_session VALUES ('s', '{\"lineage\":\"new\",\"expired_at\":42}');
         INSERT INTO harness_runner_tombstone VALUES ('s','old',1), ('s','new',0);
         INSERT INTO harness_runner_cleanup VALUES ('s','old',0,0,0), ('s','new',0,0,1);
         INSERT INTO harness_runner_entry_part VALUES ('other'), ('s');
         INSERT INTO harness_runner_send VALUES ('s', '{\"prompt\":\"private\"}');
         INSERT INTO harness_delivery VALUES ('llmr:s:1:start', '{\"request\":{\"text\":\"private\"}}');",
    )
    .unwrap();
    let finished = || retention_deletion_in_snapshot(&db, "s").unwrap();
    assert!(
        !finished(),
        "an earlier incarnation's receipt is not enough"
    );
    db.execute_batch(
        "UPDATE harness_runner_tombstone SET deleted=1;
         UPDATE harness_runner_cleanup SET host=0;",
    )
    .unwrap();
    assert!(!finished(), "the transcript projection is still present");
    db.execute(
        "DELETE FROM harness_runner_entry_part WHERE session_ref='s'",
        [],
    )
    .unwrap();
    assert!(!finished(), "the send prompt is still present");
    db.execute("UPDATE harness_runner_send SET record='{}'", [])
        .unwrap();
    assert!(!finished(), "the ledger prompt is still present");
    db.execute(
        "UPDATE harness_delivery SET receipt='{\"request\":{\"text\":\"\"}}'",
        [],
    )
    .unwrap();
    assert!(finished(), "only content-free receipts may remain");
}

/// Records on kit session `name`'s runner record that its call keyed `own` here was keyed
/// `key` by runner `carrier`, the way `ck-thalamus-harness move-sessions` records the calls
/// of a session it copied in from another runner: the record's `imported_calls`, which every
/// read surface serves the call by. Written into the module's store beside the running
/// module, as the command writes it beside a stopped one; the module reads the record
/// from the store on every request.
pub fn import_call(
    root: &Path,
    name: &str,
    own: &str,
    carrier: &str,
    key: &str,
) -> Result<(), HarnessError> {
    let name = bound_name(name);
    let binding = thalamus_harness_module::runner::Binding {
        identity: subc_protocol::BindIdentity::new(harness(), &name),
        principal: None,
        stamp: None,
        role_versions: None,
        neutral_roles: false,
        spend_keys_exhausted: false,
        person_app: false,
    };
    let conn =
        Connection::open(root.join("data/cortexkit/thalamus-harness/store.db")).map_err(error)?;
    conn.busy_timeout(std::time::Duration::from_secs(30))
        .map_err(error)?;
    let imported = json!([{"carrier": carrier, "keys": {own: key}}]);
    let changed = conn
        .execute(
            "UPDATE harness_runner_session SET record=json_set(record,'$.imported_calls',json(?2)) \
             WHERE session_ref=?1",
            rusqlite::params![
                binding.session_ref().map_err(|r| error(r.message))?,
                imported.to_string()
            ],
        )
        .map_err(error)?;
    if changed != 1 {
        return Err(error("the module's store holds no record for the session"));
    }
    Ok(())
}

/// A separate reader of the held server. Fixture mutations authenticate at the
/// current generation without sending hello or displacing the running module.
struct HostClient {
    client: Client,
    root: std::path::PathBuf,
}

type HostKey = (PathBuf, u32, String, u32, u32);

#[derive(Default)]
pub struct ReadGrants {
    grants: tokio::sync::Mutex<BTreeMap<HostKey, ProxyGrant>>,
}

impl ReadGrants {
    async fn get(&self, root: &Path, holder: &ProcessIdentity) -> Result<ProxyGrant, HarnessError> {
        self.get_with(root, holder, || async {
            let route = super::route::Route::open(&root.join("runtime/subc-connection.json"),
                json!({"op":"route.open","target":{"kind":"management_surface","module_id":"thalamus-harness"},
                    "identity":subc_protocol::BindIdentity::new("conformance-native", "read-oracle")}))
                .await.map_err(|_| error("the private native test connection is unavailable"))?;
            match route.request("harness.test_read_grant", json!({"host_id":"opencode2"})).await {
                Ok(Reply::Response(reply)) => Ok(reply),
                _ => Err(error("the private native read grant is unavailable")),
            }
        }).await
    }

    async fn get_with<F, Fut>(
        &self,
        root: &Path,
        holder: &ProcessIdentity,
        fetch: F,
    ) -> Result<ProxyGrant, HarnessError>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<Value, HarnessError>>,
    {
        let key = (
            root.to_owned(),
            holder.pid,
            holder.start.clone(),
            holder.group,
            holder.uid,
        );
        let mut grants = self.grants.lock().await;
        if let Some(grant) = grants.get(&key) {
            return Ok(grant.clone());
        }
        let reply = fetch().await?;
        let returned: ProcessIdentity = serde_json::from_value(reply["holder"].clone())
            .map_err(|_| error("the private native read grant is invalid"))?;
        if &returned != holder {
            return Err(error(
                "the private native read grant belongs to another holder",
            ));
        }
        let grant: ProxyGrant = serde_json::from_value(reply["grant"].clone())
            .map_err(|_| error("the private native read grant is invalid"))?;
        grants.insert(key, grant.clone());
        Ok(grant)
    }

    /// Ask while the module is healthy, before a restart experiment takes it away.
    pub(super) async fn prepare(&self, root: &Path) -> Result<(), HarnessError> {
        let record = thalamus_holder::record::read_record(
            &root.join("data/cortexkit/thalamus-harness/holders/opencode2.json"),
        )
        .map_err(error)?
        .ok_or_else(|| error("the shared server has no holder record"))?;
        self.get(root, &record.holder.identity).await?;
        Ok(())
    }
}

impl std::ops::Deref for HostClient {
    type Target = Client;
    fn deref(&self) -> &Client {
        &self.client
    }
}

impl HostClient {
    async fn request(
        &self,
        method: &str,
        path: &str,
        body: Option<Value>,
    ) -> Result<Option<Value>, HarnessError> {
        if method == "GET" || method == "HEAD" {
            return self.client.request(method, path, body).await.map_err(error);
        }
        use thalamus_harness_module::process_identity::read_identity;
        use thalamus_holder::record::read_record;
        let record = read_record(
            &self
                .root
                .join("data/cortexkit/thalamus-harness/holders/opencode2.json"),
        )
        .map_err(error)?
        .ok_or_else(|| error("the native fixture has no held server"))?;
        let witness: Value = serde_json::from_slice(
            &std::fs::read(self.root.join("instance-grant"))
                .map_err(|_| error("the private native-write grant is unavailable"))?,
        )
        .map_err(|_| error("the private native-write grant is not ready"))?;
        if witness["generation"].as_u64() != Some(record.highest_generation)
            || witness["holder"] != serde_json::to_value(&record.holder.identity).map_err(error)?
            || read_identity(record.holder.identity.pid)
                .map_err(error)?
                .as_ref()
                != Some(&record.holder.identity)
        {
            return Err(error(
                "the private native-write grant belongs to a retired instance",
            ));
        }
        let field = |name| {
            witness[name]
                .as_str()
                .map(str::to_owned)
                .ok_or_else(|| error("the private native-write grant is incomplete"))
        };
        let client = Client::through_holder(thalamus_harness_opencode::http::HolderEndpoint {
            base_url: field("endpoint")?,
            token: field("token")?,
            generation: Some(record.highest_generation),
        })
        .map_err(error)?;
        client.request(method, path, body).await.map_err(error)
    }
}

/// A cached grant and the kit session's independent native id.
async fn host(
    root: &Path,
    name: &str,
    grants: &ReadGrants,
) -> Result<(HostClient, String), HarnessError> {
    use thalamus_holder::record::read_record;
    let folder = root.join("data/cortexkit/thalamus-harness/holders");
    let record = read_record(&folder.join("opencode2.json"))
        .map_err(error)?
        .ok_or_else(|| error("the shared server has no holder record"))?;
    let grant = grants.get(root, &record.holder.identity).await?;
    let client = Client::through_holder(thalamus_harness_opencode::http::HolderEndpoint {
        base_url: grant.endpoint,
        token: grant.token,
        generation: None,
    })
    .map_err(|_| error("the private native read grant has no valid endpoint"))?;
    let native = session(root, name)?["host"]["native_id"]
        .as_str()
        .ok_or_else(|| error("the session has no OpenCode 2 session yet"))?
        .to_owned();
    Ok((
        HostClient {
            client,
            root: root.into(),
        },
        native,
    ))
}

pub(super) async fn execution_workdir(
    root: &Path,
    name: &str,
    grants: &ReadGrants,
) -> Result<String, HarnessError> {
    let (client, id) = host(root, name, grants).await?;
    client
        .session(&id)
        .await
        .map_err(error)?
        .and_then(|session| session["location"]["directory"].as_str().map(str::to_owned))
        .ok_or_else(|| error("OpenCode did not record its native session location"))
}

/// Every message the server holds for `native`, oldest first.
async fn messages(client: &Client, native: &str) -> Result<Vec<Value>, HarnessError> {
    let mut all = Vec::new();
    let mut cursor: Option<String> = None;
    loop {
        let (rows, cursors) = client
            .messages(native, "asc", cursor.as_deref(), 200)
            .await
            .map_err(error)?;
        all.extend(rows);
        match cursors["next"].as_str() {
            Some(next) => cursor = Some(next.to_owned()),
            None => return Ok(all),
        }
    }
}

/// Import the settled native messages into the receiving server, leaving the
/// receiving runner to discover them during adoption.
pub(super) async fn stage_moved_history(
    from: &Path,
    to: &Path,
    name: &str,
    receiving_session: &str,
    grants: &ReadGrants,
) -> Result<(), HarnessError> {
    let (source, id) = host(from, name, grants).await?;
    let (receiver, _) = host(to, receiving_session, grants).await?;
    let mut info = source
        .session(&id)
        .await
        .map_err(error)?
        .ok_or_else(|| error("OpenCode no longer has the source session"))?;
    info["location"]["directory"] = json!(to.join("project"));
    let mut rows = messages(&source, &id).await?;
    for row in &mut rows {
        if let Some(metadata) = row.get_mut("metadata").and_then(Value::as_object_mut) {
            metadata.remove(DELIVERY_KEY);
        }
    }
    let imported = receiver
        .request(
            "POST",
            "/api/experimental/session/import",
            Some(json!({
                "info": info, "messages": rows,
            })),
        )
        .await?;
    if !imported.is_some_and(|session| session["id"] == id) {
        return Err(error("OpenCode did not import the source session"));
    }
    Ok(())
}

/// Read the child's native tool results, including the eighth call's refusal,
/// which does not appear in any subsequent model request.
pub async fn fork_tool_results(
    root: &Path,
    session: &str,
    fork: &str,
    grants: &ReadGrants,
) -> Result<Vec<String>, HarnessError> {
    let id = fork
        .strip_prefix("fork_")
        .ok_or_else(|| error("expected a public fork id"))?;
    let child = format!("ses_fork{id}");
    let (client, _) = host(root, session, grants).await?;
    Ok(messages(&client, &child)
        .await?
        .iter()
        .filter_map(|message| message["content"].as_array())
        .flatten()
        .filter(|part| part["type"] == "tool")
        .map(tool_result_text)
        .collect())
}

fn tool_result_text(item: &Value) -> String {
    match &item["state"]["content"] {
        Value::String(text) => text.clone(),
        blocks => blocks
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|block| block["text"].as_str())
            .collect(),
    }
}

fn api(native: &str, rest: &str) -> String {
    format!("/api/session/{native}/{rest}")
}

/// The tool result a notice rode (a send delivered with that result rather than as a
/// message of its own), read from the server's own store: the assistant
/// message holding the call made with `arguments`, the tool item's index in that
/// message's content, the call's key (`<message id>/<call id>`, as the runner keys it)
/// and the result's text as OpenCode 2 stored it, without anything appended to it.
pub async fn notices_stored_output(
    root: &Path,
    name: &str,
    arguments: &Value,
    grants: &ReadGrants,
) -> Result<(String, u32, String, String), HarnessError> {
    let (client, native) = host(root, name, grants).await?;
    for message in messages(&client, &native).await? {
        let Some(items) = message["content"].as_array() else {
            continue;
        };
        for (index, item) in items.iter().enumerate() {
            if item["type"] != "tool" || item["state"]["input"] != *arguments {
                continue;
            }
            let mid = message["id"]
                .as_str()
                .ok_or_else(|| error("a message has no id"))?;
            let call = item["id"]
                .as_str()
                .ok_or_else(|| error("a tool item has no id"))?;
            let output = tool_result_text(item);
            return Ok((
                mid.to_owned(),
                u32::try_from(index).map_err(error)?,
                format!("{mid}/{call}"),
                output,
            ));
        }
    }
    Err(error("no stored tool call was made with those arguments"))
}

/// The names in the server's command menu that the runner registered.
///
/// The kit asks for the commands a runner listed in its host's menu. OpenCode's
/// `GET /api/command` answers with the whole menu, which also holds the host's own
/// built-ins and its installed skills; no runner registered those. llm-runner CONTRACT
/// §9.10 allows a runner exactly two menu forms for a command frozen in the session's
/// baseline: its own `name`, or `<module>-<name>` when that name is already taken. A
/// menu entry is therefore counted as the runner's when it is a frozen name, or ends in
/// `-<name>` for one. Any prefix counts, not only the declaring provider's, so a runner
/// that qualified a command with the wrong module is still caught.
pub async fn runner_commands(
    root: &Path,
    name: &str,
    frozen: &[cortexkit_role_llm_runner::user_commands::FrozenUserCommand],
    grants: &ReadGrants,
) -> Result<Vec<String>, HarnessError> {
    let (client, _) = host(root, name, grants).await?;
    let directory = root.join("project");
    let path = format!(
        "/api/command?location[directory]={}",
        directory.to_string_lossy()
    );
    let menu = client
        .request("GET", &path, None)
        .await
        .map_err(error)?
        .ok_or_else(|| error("the server serves no command menu"))?;
    runner_command_names(&menu, frozen)
}

pub fn runner_command_names(
    menu: &Value,
    frozen: &[cortexkit_role_llm_runner::user_commands::FrozenUserCommand],
) -> Result<Vec<String>, HarnessError> {
    let registered = |name: &str| {
        frozen.iter().any(|command| {
            name == command.command.name
                || name
                    .strip_suffix(&command.command.name)
                    .is_some_and(|prefix| prefix.len() > 1 && prefix.ends_with('-'))
        })
    };
    Ok(command_names(menu)?
        .into_iter()
        .filter(|name| registered(name))
        .collect())
}

fn command_names(value: &Value) -> Result<Vec<String>, HarnessError> {
    value
        .as_array()
        .ok_or_else(|| error("native command list is not an array"))?
        .iter()
        .map(|command| {
            command["name"]
                .as_str()
                .map(str::to_owned)
                .ok_or_else(|| error("native command has no name"))
        })
        .collect()
}

#[test]
fn native_command_observation_rejects_missing_or_malformed_menus() {
    assert!(command_names(&Value::Null).is_err());
    assert!(command_names(&json!({"error":"endpoint failed"})).is_err());
    assert!(command_names(&json!([{}])).is_err());
    assert_eq!(
        command_names(
            &json!([{"name":"init"},{"name":"ctx-status"},{"name":"conformance-tools-ctx-wrapup"}])
        )
        .unwrap(),
        ["init", "ctx-status", "conformance-tools-ctx-wrapup"]
    );
    assert!(command_names(&json!([])).unwrap().is_empty());
}

/// A fresh host's own menu: two built-in commands and one bundled skill, none registered
/// by the runner.
#[test]
fn native_command_observation_reports_only_runner_registered_names() {
    let frozen: Vec<cortexkit_role_llm_runner::user_commands::FrozenUserCommand> =
        serde_json::from_value(json!([
            {"provider":"conformance-tools","name":"ctx-status","description":"status"},
            {"provider":"conformance-tools","name":"ctx-wrapup","description":"wrap up"}
        ]))
        .unwrap();
    let host = json!([
        {"name":"init","source":"command"},
        {"name":"review","source":"command","subtask":true},
        {"name":"customize-opencode","source":"skill"}
    ]);
    assert!(runner_command_names(&host, &frozen).unwrap().is_empty());
    // A frozen name and any module-qualified alias of one are the runner's;
    // the host's own entries around them are still left out.
    let mut leaked = host.as_array().unwrap().clone();
    leaked.push(json!({"name":"ctx-status"}));
    leaked.push(json!({"name":"conformance-tools-ctx-wrapup"}));
    leaked.push(json!({"name":"other-module-ctx-wrapup"}));
    leaked.push(json!({"name":"-ctx-wrapup"}));
    leaked.push(json!({"name":"ctx-statusx"}));
    assert_eq!(
        runner_command_names(&Value::Array(leaked), &frozen).unwrap(),
        [
            "ctx-status",
            "conformance-tools-ctx-wrapup",
            "other-module-ctx-wrapup"
        ]
    );
    // Without frozen commands nothing in the menu can be the runner's, but a
    // malformed menu is still an error rather than an empty observation.
    assert!(runner_command_names(&host, &[]).unwrap().is_empty());
    assert!(runner_command_names(&json!([{}]), &frozen).is_err());
}

/// Undo `mid` and everything after it on the server, the way OpenCode 2's own client
/// does: stage the revert, then commit it. OpenCode stages from the user message that
/// starts `mid`'s turn, so the commit removes from that boundary.
pub async fn revert(
    root: &Path,
    name: &str,
    mid: &str,
    grants: &ReadGrants,
) -> Result<(), HarnessError> {
    let (client, native) = host(root, name, grants).await?;
    let before = messages(&client, &native).await?;
    let requested = before
        .iter()
        .position(|message| message["id"] == mid)
        .ok_or_else(|| error("native revert target missing"))?;
    let staged = client
        .request(
            "POST",
            &api(&native, "revert/stage"),
            Some(json!({"messageID": mid})),
        )
        .await
        .map_err(error)?
        .ok_or_else(|| error("the server holds no such session"))?;
    let effective = staged["messageID"].as_str().unwrap_or(mid).to_owned();
    client
        .request("POST", &api(&native, "revert/commit"), None)
        .await
        .map_err(error)?;
    let from = before
        .iter()
        .position(|message| message["id"] == effective.as_str())
        .filter(|from| *from <= requested)
        .ok_or_else(|| error("native undo boundary does not cover its requested target"))?;
    let after = messages(&client, &native).await?;
    let ids = |rows: &[Value]| rows.iter().map(|row| row["id"].clone()).collect::<Vec<_>>();
    if ids(&after) != ids(&before[..from]) {
        return Err(error(
            "native revert did not preserve exactly the surviving prefix",
        ));
    }
    eprintln!(
        "KIT_NATIVE_REVERT {}",
        json!({"native_session":native,"target":mid,"effective_target":effective,"removed":before.len()-from,"surviving":ids(&after)})
    );
    Ok(())
}

/// OpenCode 2 has no way to remove one older message and keep the later ones: its only
/// removal is an undo, which takes everything after the undone message too.
pub async fn renumber_output_refs(_root: &Path, _name: &str) -> Result<(), HarnessError> {
    Err(error(
        "OpenCode 2 can't remove one older message and keep the later ones",
    ))
}

async fn public_value<R: RunnerRoute + ?Sized>(
    route: &R,
    method: &str,
    params: Value,
) -> Option<Value> {
    match route.request(method, params).await {
        Ok(Reply::Response(value)) => Some(value),
        _ => None,
    }
}

async fn public_history_mids<R: RunnerRoute + ?Sized>(
    route: &R,
    version: u64,
) -> Option<Vec<String>> {
    let mut cursor = None;
    let mut cursors = std::collections::BTreeSet::new();
    let mut mids = std::collections::BTreeSet::new();
    let mut pages = Vec::new();
    for _ in 0..1000 {
        let params = match &cursor {
            Some(cursor) => json!({"cursor":cursor,"limit":2}),
            None => json!({"limit":2}),
        };
        let page = public_value(route, "session.history", params).await?;
        if page["history_version"].as_u64()? != version {
            return None;
        }
        let entries = page["messages"].as_array()?;
        let mut ids = Vec::new();
        for entry in entries {
            let mid = entry["mid"].as_str()?.to_owned();
            if !mids.insert(mid.clone()) {
                return None;
            }
            ids.push(mid);
        }
        cursor = page["older"].as_str().map(str::to_owned);
        if cursor.is_some() && ids.is_empty() {
            return None;
        }
        pages.push(ids);
        let Some(next) = &cursor else {
            return Some(pages.into_iter().rev().flatten().collect());
        };
        if !cursors.insert(next.clone()) {
            return None;
        }
    }
    None
}

pub struct RevertObservation {
    before: u64,
    surviving: Vec<String>,
    removed: usize,
}

pub async fn revert_observation<R: RunnerRoute + ?Sized>(
    route: &R,
    mid: &str,
) -> Option<RevertObservation> {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let before =
            public_value(route, "session.head", json!({})).await?["history_version"].as_u64()?;
        let mids = public_history_mids(route, before).await?;
        let from = mids.iter().position(|candidate| candidate == mid)?;
        Some(RevertObservation {
            before,
            surviving: mids[..from].to_vec(),
            removed: mids.len() - from,
        })
    })
    .await
    .ok()
    .flatten()
}

/// Observe the runner's removal-triggered repair through session.head and
/// newest/older session.history pages. The five-second observation timeout
/// returns unit, leaving the native revert result alone to decide hook success.
pub async fn observe_revert<R: RunnerRoute + ?Sized>(
    route: &R,
    baseline: Option<RevertObservation>,
) {
    observe_revert_with_budget(route, baseline, std::time::Duration::from_secs(5)).await;
}

async fn observe_revert_with_budget<R: RunnerRoute + ?Sized>(
    route: &R,
    baseline: Option<RevertObservation>,
    budget: std::time::Duration,
) {
    let mut last_version = None;
    let observed = if let Some(RevertObservation {
        before, surviving, ..
    }) = &baseline
    {
        tokio::time::timeout(budget, async {
            loop {
                if let Some(version) = public_value(route, "session.head", json!({}))
                    .await
                    .and_then(|head| head["history_version"].as_u64())
                {
                    last_version = Some(version);
                    if version > *before {
                        if let Some(mids) = public_history_mids(route, version).await {
                            if mids == *surviving {
                                return true;
                            }
                        }
                    }
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap_or(false)
    } else {
        false
    };
    eprintln!(
        "KIT_REVERT_OBSERVED {}",
        json!({"observed":observed,"before_version":baseline.as_ref().map(|state|state.before),"after_version":last_version,"removed_mids":baseline.as_ref().map(|state|state.removed)})
    );
}

/// Every message OpenCode 2 stores for kit session `name`, oldest first, read from the
/// shared server.
pub async fn stored_messages(
    root: &Path,
    name: &str,
    grants: &ReadGrants,
) -> Result<Vec<Value>, HarnessError> {
    let (client, native) = host(root, name, grants).await?;
    messages(&client, &native).await
}

pub async fn active(root: &Path, name: &str, grants: &ReadGrants) -> Result<bool, HarnessError> {
    let (client, native) = host(root, name, grants).await?;
    client.active(&native).await.map_err(error)
}

pub fn pending_stops(root: &Path, name: &str) -> Result<usize, HarnessError> {
    let reference = session_reference(name)?;
    let connection = Connection::open_with_flags(
        root.join("data/cortexkit/thalamus-harness/store.db"),
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .map_err(error)?;
    let count: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM harness_runner_deferred_interrupts WHERE session_ref=?1",
            [reference],
            |row| row.get(0),
        )
        .map_err(error)?;
    usize::try_from(count).map_err(error)
}

pub fn tool_call_record(root: &Path, name: &str, key: &str) -> Result<Value, HarnessError> {
    let reference = session_reference(name)?;
    let connection = Connection::open_with_flags(
        root.join("data/cortexkit/thalamus-harness/store.db"),
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .map_err(error)?;
    connection
        .query_row(
            "SELECT incarnation,provider_key,state,dispatches,changed_at FROM harness_runner_tool_call WHERE session_ref=?1 AND call_key=?2",
            [&reference, key],
            |row| {
                let unsigned = |column| {
                    let value: i64 = row.get(column)?;
                    u64::try_from(value)
                        .map_err(|_| rusqlite::Error::IntegralValueOutOfRange(column, value))
                };
                Ok(json!({
                    "incarnation":row.get::<_, String>(0)?,
                    "provider_key":row.get::<_, String>(1)?,
                    "state":row.get::<_, String>(2)?,
                    "dispatches":unsigned(3)?,
                    "changed_at":unsigned(4)?,
                }))
            },
        )
        .map_err(error)
}

pub fn recovery_snapshot(root: &Path, name: &str) -> Result<Value, HarnessError> {
    let reference = session_reference(name)?;
    let connection = Connection::open_with_flags(
        root.join("data/cortexkit/thalamus-harness/store.db"),
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .map_err(error)?;
    let rows = |table: &str| -> Result<Vec<String>, HarnessError> {
        connection
            .prepare(&format!(
                "SELECT record FROM {table} WHERE session_ref=?1 ORDER BY record"
            ))
            .map_err(error)?
            .query_map([&reference], |row| row.get(0))
            .map_err(error)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(error)
    };
    let events: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM harness_runner_event WHERE session_ref=?1",
            [&reference],
            |row| row.get(0),
        )
        .map_err(error)?;
    let events = usize::try_from(events).map_err(error)?;
    Ok(
        json!({"session":rows("harness_runner_session")?,"sends":rows("harness_runner_send")?,"runs":rows("harness_runner_run")?,"events":events}),
    )
}

pub fn record_native_message_schema(root: &Path, name: &str) -> Result<(), HarnessError> {
    if std::env::var("KIT_NATIVE_SCHEMA").ok().as_deref() != Some("1") {
        return Ok(());
    }
    let native = session(root, name)?["host"]["native_id"]
        .as_str()
        .ok_or_else(|| error("no native session for schema evidence"))?
        .to_owned();
    let connection = Connection::open_with_flags(
        root.join("data/cortexkit/thalamus-harness/opencode2-server/data/opencode/opencode.db"),
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .map_err(error)?;
    let schema = connection.prepare("SELECT name,sql FROM sqlite_master WHERE name IN ('session_message','session_part') ORDER BY name").map_err(error)?
        .query_map([],|row| Ok((row.get::<_,String>(0)?,row.get::<_,String>(1)?))).map_err(error)?
        .collect::<Result<Vec<_>,_>>().map_err(error)?;
    let rows = connection
        .prepare(
            "SELECT id,type,data FROM session_message WHERE session_id=?1 ORDER BY seq LIMIT 2",
        )
        .map_err(error)?
        .query_map([native], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
            ))
        })
        .map_err(error)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(error)?;
    std::fs::write(
        root.join("native-message-schema.log"),
        serde_json::to_vec_pretty(&json!({"schema":schema,"synthetic_messages":rows}))
            .map_err(error)?,
    )
    .map_err(error)
}

/// The module store's reference for kit session `name`.
pub(super) fn session_reference(name: &str) -> Result<String, HarnessError> {
    let binding = thalamus_harness_module::runner::Binding {
        identity: subc_protocol::BindIdentity::new(harness(), bound_name(name)),
        principal: None,
        stamp: None,
        role_versions: None,
        neutral_roles: false,
        spend_keys_exhausted: false,
        person_app: false,
    };
    binding.session_ref().map_err(|r| error(r.message))
}

/// Borrow the test-support idle-start selection gate to model §9.24's parked
/// session: real accepted sends stay in the store without an active run. Releasing
/// the marker lets normal observation start them; no receipt or run is fabricated.
pub fn hold_retention_queue(root: &Path, name: &str, hold: bool) -> Result<(), HarnessError> {
    let directory = root.join("idle-queue-holds");
    let marker =
        thalamus_harness_module::runner::test_queue::marker(&directory, &session_reference(name)?);
    if hold {
        std::fs::create_dir_all(directory).map_err(error)?;
        std::fs::write(marker, b"").map_err(error)?;
    } else {
        std::fs::remove_file(marker).map_err(error)?;
    }
    Ok(())
}

#[test]
fn retention_queue_hold_is_session_local_and_released_without_store_writes() {
    let root = tempfile::tempdir().unwrap();
    hold_retention_queue(root.path(), "cf-send_promote_parked-1", true).unwrap();
    let directory = root.path().join("idle-queue-holds");
    let marker = thalamus_harness_module::runner::test_queue::marker(
        &directory,
        &session_reference("cf-send_promote_parked-1").unwrap(),
    );
    assert!(marker.is_file());
    assert!(!thalamus_harness_module::runner::test_queue::marker(
        &directory,
        &session_reference("cf-send_promote_parked-2").unwrap(),
    )
    .exists());
    hold_retention_queue(root.path(), "cf-send_promote_parked-1", false).unwrap();
    assert!(!marker.exists());
    assert!(!root.path().join("data").exists());
}

/// Every send the module's store holds for kit session `name`, in the order the module
/// numbered them: the send's id and its record as stored. A send is there once the module
/// accepted it, before anything reaches the host. A store not yet created holds none.
pub fn sends(root: &Path, name: &str) -> Result<Vec<(String, Value)>, HarnessError> {
    sends_for_ref(root, &session_reference(name)?)
}

fn sends_for_ref(root: &Path, reference: &str) -> Result<Vec<(String, Value)>, HarnessError> {
    let path = root.join("data/cortexkit/thalamus-harness/store.db");
    if !path.exists() {
        return Ok(Vec::new());
    }
    let conn =
        Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).map_err(error)?;
    let created: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='harness_runner_send')",
            [],
            |row| row.get(0),
        )
        .map_err(error)?;
    if !created {
        return Ok(Vec::new());
    }
    let mut statement = conn
        .prepare(
            "SELECT send_id, record FROM harness_runner_send WHERE session_ref=?1 ORDER BY seq",
        )
        .map_err(error)?;
    let rows: Vec<(String, String)> = statement
        .query_map([&reference], |row| Ok((row.get(0)?, row.get(1)?)))
        .and_then(|rows| rows.collect())
        .map_err(error)?;
    rows.into_iter()
        .map(|(send_id, record)| Ok((send_id, serde_json::from_str(&record).map_err(error)?)))
        .collect()
}

/// The metadata member under which the Thalamus plugin names, on each message it hands
/// OpenCode 2, the module's delivery that message came from (the module's
/// `entry_codec::opencode2::DELIVERY_KEY`, which is private to the module).
const DELIVERY_KEY: &str = "cortexkit_delivery";

/// The text a stored OpenCode 2 message shows: a user message's `text`, or the text items
/// of its `content`.
fn message_text(message: &Value) -> String {
    if let Some(text) = message["text"].as_str() {
        return text.to_owned();
    }
    message["content"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|item| item["text"].as_str())
        .collect::<Vec<_>>()
        .join("\n")
}

/// A Claude Code or Pi message's content is either text or a list of typed blocks.
pub(super) fn content_text(content: &Value) -> String {
    match content {
        Value::String(text) => text.clone(),
        Value::Array(blocks) => blocks
            .iter()
            .filter(|block| block["type"] == "text")
            .filter_map(|block| block["text"].as_str())
            .collect::<Vec<_>>()
            .join("\n"),
        _ => String::new(),
    }
}

/// Every notice a module sent into kit session `name`, as the stores keep it: each send
/// in the module's store whose record names its sender and carries the `notice` mark, with
/// that sender and the notice's text. The text is the send's prompt while the module still
/// keeps it, else the text the selected host stored for that send's delivery in its
/// native history. Nothing here is read from a runner reply.
pub async fn provider_notices(
    root: &Path,
    name: &str,
    selected: Host,
    grants: &ReadGrants,
) -> Result<Vec<Value>, HarnessError> {
    let reference = session_ref_for_host(name, selected)?;
    let notices: Vec<(String, Value)> = sends_for_ref(root, &reference)?
        .into_iter()
        .filter(|(_, record)| record["sender"].is_string() && record["marks"]["notice"] == true)
        .collect();
    let missing: Vec<&str> = notices
        .iter()
        .filter(|(_, record)| !record["prompt"].is_string())
        .filter_map(|(_, record)| record["delivery_id"].as_str())
        .collect();
    let stored = if missing.is_empty() {
        BTreeMap::new()
    } else {
        match selected {
            Host::OpenCode2 => match host(root, name, grants).await {
                Ok((client, native)) => {
                    opencode_notice_texts(&messages(&client, &native).await?, &missing)
                }
                Err(_) => BTreeMap::new(),
            },
            Host::ClaudeCode => super::claude_code::delivered_notice_texts(
                root,
                &session_for_ref(root, &reference)?,
                &missing,
            )?,
            Host::Pi => super::pi::delivered_notice_texts(
                root,
                &session_for_ref(root, &reference)?,
                &missing,
            )?,
        }
    };
    Ok(notices
        .into_iter()
        .map(|(send_id, record)| {
            let text = record["prompt"]
                .as_str()
                .or_else(|| {
                    stored
                        .get(record["delivery_id"].as_str()?)
                        .map(String::as_str)
                })
                .unwrap_or_default();
            json!({"send_id": send_id, "sender": record["sender"],
                "notice": record["marks"]["notice"], "text": text})
        })
        .collect())
}

fn opencode_notice_texts(messages: &[Value], deliveries: &[&str]) -> BTreeMap<String, String> {
    deliveries
        .iter()
        .map(|&id| {
            let text = messages
                .iter()
                .filter(|message| message["metadata"][DELIVERY_KEY]["delivery_id"] == id)
                .map(message_text)
                .collect::<Vec<_>>()
                .join("\n");
            (id.to_owned(), text)
        })
        .collect()
}

/// The native message id named by the ledger receipt for this exact delivery.
pub(super) fn delivery_message_ids(
    root: &Path,
    deliveries: &[&str],
) -> Result<BTreeMap<String, String>, HarnessError> {
    let conn = Connection::open_with_flags(
        root.join("data/cortexkit/thalamus-harness/store.db"),
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .map_err(error)?;
    let mut statement = conn
        .prepare("SELECT json_extract(receipt, '$.host_metadata.message_id') FROM harness_delivery WHERE id=?1")
        .map_err(error)?;
    let mut result = BTreeMap::new();
    for &id in deliveries {
        if let Some(mid) = statement
            .query_row([id], |row| row.get::<_, Option<String>>(0))
            .optional()
            .map_err(error)?
            .flatten()
        {
            result.insert(id.to_owned(), mid);
        }
    }
    Ok(result)
}

#[cfg(test)]
mod provider_notice_tests {
    use super::*;

    const SESSION: &str = "cf-call_yield_stop_never_withdraws-1";
    const DELIVERY: &str = "llmr:notice:join";
    const TEXT: &str = "Late result for call msg_4/tool_5\nDone.";

    fn store(root: &Path, host: Host, session: Value) -> Connection {
        let path = root.join("data/cortexkit/thalamus-harness/store.db");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let conn = Connection::open(path).unwrap();
        conn.execute_batch(
            "CREATE TABLE harness_runner_session (session_ref TEXT PRIMARY KEY, record TEXT);
             CREATE TABLE harness_runner_send (session_ref TEXT, seq INTEGER, send_id TEXT, record TEXT);
             CREATE TABLE harness_delivery (id TEXT PRIMARY KEY, receipt TEXT);",
        )
        .unwrap();
        let reference = session_ref_for_host(SESSION, host).unwrap();
        conn.execute(
            "INSERT INTO harness_runner_session VALUES (?1, ?2)",
            [&reference, &session.to_string()],
        )
        .unwrap();
        for (index, send_id, delivery, prompt, notice) in [
            (1, "late-result", DELIVERY, None, true),
            (
                2,
                "queued",
                "llmr:queued:join",
                Some("Still in the store."),
                true,
            ),
            (3, "plain", "llmr:plain:join", Some("Not a notice."), false),
            (4, "not-landed", "llmr:missing:join", None, true),
        ] {
            conn.execute(
                "INSERT INTO harness_runner_send VALUES (?1, ?2, ?3, ?4)",
                rusqlite::params![
                    reference,
                    index,
                    send_id,
                    json!({"sender":"conformance-tools", "delivery_id":delivery,
                        "marks":{"notice":notice}, "prompt":prompt})
                    .to_string(),
                ],
            )
            .unwrap();
        }
        conn
    }

    fn write_rows(file: &Path, rows: &[Value]) {
        use std::io::Write;

        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        let mut file = std::fs::File::create(file).unwrap();
        for row in rows {
            writeln!(file, "{row}").unwrap();
        }
    }

    async fn assert_notices(root: &Path, host: Host) {
        assert_eq!(
            provider_notices(root, SESSION, host, &ReadGrants::default())
                .await
                .unwrap(),
            [
                json!({"send_id":"late-result", "sender":"conformance-tools", "notice":true, "text":TEXT}),
                json!({"send_id":"queued", "sender":"conformance-tools", "notice":true, "text":"Still in the store."}),
                json!({"send_id":"not-landed", "sender":"conformance-tools", "notice":true, "text":""}),
            ],
        );
    }

    #[tokio::test]
    async fn claude_code_provider_notice_after_prompt_cleared() {
        let root = tempfile::tempdir().unwrap();
        let _conn = store(
            root.path(),
            Host::ClaudeCode,
            json!({"host":{"native_id":"cc"}}),
        );
        let uuid = "89402a41-774d-40d0-886c-919e942302ae";
        let user = |uuid, content| json!({"type":"user", "uuid":uuid, "message":{"role":"user", "content":content}});
        let content = json!([{"type":"text", "text":TEXT}, {"type":"image"}]);
        for notice in [
            user(uuid, content.clone()),
            // One that joined a running turn.
            json!({"type":"attachment", "uuid":"its-own", "attachment":
                {"type":"queued_command", "source_uuid":uuid, "prompt":content}}),
        ] {
            write_rows(
                &root.path().join("data/cortexkit/thalamus-harness/claude-code/sessions/cc/config/projects/project/cc.jsonl"),
                &[
                    user("another-input", json!("An unrelated Claude Code prompt.")),
                    notice,
                    json!({"type":"assistant", "uuid":uuid, "message":{"role":"assistant", "content":"not a user prompt"}}),
                ],
            );
            assert_notices(root.path(), Host::ClaudeCode).await;
        }
    }

    #[tokio::test]
    async fn pi_provider_notice_after_prompt_cleared() {
        let root = tempfile::tempdir().unwrap();
        let file = root.path().join("pi/session.jsonl");
        let conn = store(
            root.path(),
            Host::Pi,
            json!({"content":{"harness":"pi", "file":file}}),
        );
        conn.execute(
            "INSERT INTO harness_delivery VALUES (?1, ?2)",
            [DELIVERY, r#"{"host_metadata":{"message_id":"right-mid"}}"#],
        )
        .unwrap();
        let user = |mid, text| json!({"id":mid, "type":"message", "message":{"role":"user", "content":text}});
        write_rows(
            &file,
            &[
                user("other-mid", "An unrelated Pi prompt."),
                user("right-mid", TEXT),
                json!({"id":"custom-mid", "type":"custom_message", "customType":"other-extension",
                    "details":{"delivery_id":DELIVERY}, "content":"not a Thalamus notice"}),
            ],
        );
        assert_notices(root.path(), Host::Pi).await;

        conn.execute("DELETE FROM harness_delivery", []).unwrap();
        write_rows(
            &file,
            &[
                user("right-mid", "Not a match without the receipt."),
                json!({"id":"wrong-notice", "type":"custom_message", "customType":"thalamus-notice",
                    "details":{"delivery_id":"another-delivery"}, "content":"another delivery"}),
                json!({"id":"right-notice", "type":"custom_message", "customType":"thalamus-notice",
                    "details":{"delivery_id":DELIVERY}, "content":TEXT}),
            ],
        );
        assert_notices(root.path(), Host::Pi).await;
    }
}

/// The person types `prompt` into the session on the shared server, as their attached
/// app would; OpenCode starts the turn itself. Returns once OpenCode holds the message.
pub async fn person_turn(
    root: &Path,
    name: &str,
    prompt: &str,
    grants: &ReadGrants,
) -> Result<(), HarnessError> {
    let (client, native) = host(root, name, grants).await?;
    client
        .request(
            "POST",
            &api(&native, "prompt"),
            Some(json!({"text": prompt})),
        )
        .await
        .map_err(error)?
        .ok_or_else(|| error("the server holds no such session"))?;
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        let held = messages(&client, &native)
            .await?
            .iter()
            .any(|message| message["type"] == "user" && message["text"] == prompt);
        if held {
            return Ok(());
        }
        if tokio::time::Instant::now() > deadline {
            return Err(error("the head never stored the person's message"));
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

pub type EventPosition = (i64, i64);

/// The independent SQL event rows and positions after the public cursor, before wire projection.
pub fn stored_controls(
    root: &Path,
    name: &str,
    cursor: &Value,
) -> Result<Vec<(EventPosition, Value)>, HarnessError> {
    let reference = session_reference(name)?;
    let wal = cursor["wal_seq"]
        .as_u64()
        .ok_or_else(|| error("saved cursor has no wal_seq"))?;
    let sub = cursor["sub_index"]
        .as_u64()
        .ok_or_else(|| error("saved cursor has no sub_index"))?;
    let wal = i64::try_from(wal).map_err(error)?;
    let sub = i64::try_from(sub).map_err(error)?;
    let connection = Connection::open_with_flags(
        root.join("data/cortexkit/thalamus-harness/store.db"),
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .map_err(error)?;
    let rows: Vec<(EventPosition, String)> = connection
        .prepare(
            "SELECT wal_seq, sub_index, event FROM harness_runner_event
             WHERE session_ref=?1 AND (wal_seq>?2 OR (wal_seq=?2 AND sub_index>?3))
             ORDER BY wal_seq, sub_index",
        )
        .map_err(error)?
        .query_map(rusqlite::params![reference, wal, sub], |row| {
            Ok(((row.get(0)?, row.get(1)?), row.get(2)?))
        })
        .map_err(error)?
        .collect::<Result<_, _>>()
        .map_err(error)?;
    rows.into_iter()
        .map(|(position, row)| Ok((position, serde_json::from_str(&row).map_err(error)?)))
        .collect()
}

#[cfg(test)]
mod revert_observer_tests {
    use super::*;
    use std::collections::VecDeque;
    use std::sync::Mutex;

    struct Reads {
        replies: Mutex<VecDeque<(&'static str, Value)>>,
        calls: Mutex<Vec<String>>,
    }
    impl Reads {
        fn new(replies: Vec<(&'static str, Value)>) -> Self {
            Self {
                replies: Mutex::new(replies.into()),
                calls: Mutex::new(Vec::new()),
            }
        }
    }
    #[async_trait::async_trait]
    impl RunnerRoute for Reads {
        async fn request(
            &self,
            method: &str,
            params: Value,
        ) -> Result<Reply, cortexkit_role_llm_runner_conformance::RouteFailure> {
            assert!(
                matches!(method, "session.head" | "session.history"),
                "observer attempted {method}"
            );
            if method == "session.history" {
                assert_eq!(params["limit"], 2);
            }
            self.calls.lock().unwrap().push(method.to_owned());
            let reply = self.replies.lock().unwrap().pop_front();
            if let Some((expected, value)) = reply {
                assert_eq!(method, expected);
                return Ok(Reply::Response(value));
            }
            std::future::pending().await
        }
        async fn subscribe(
            &self,
            _: Value,
        ) -> Result<
            cortexkit_role_llm_runner_conformance::SubscribeOutcome,
            cortexkit_role_llm_runner_conformance::RouteFailure,
        > {
            panic!("the observer must only read session.head and session.history");
        }
    }
    fn history(version: u64, mids: &[&str], older: Option<&str>) -> Value {
        json!({"history_version":version,"messages":mids.iter().map(|mid|json!({"mid":mid})).collect::<Vec<_>>(),"older":older})
    }

    #[tokio::test]
    async fn waits_for_version_and_every_older_page() {
        let route = Reads::new(vec![
            ("session.head", json!({"history_version":3})),
            ("session.history", history(3, &["c", "d"], Some("before"))),
            ("session.history", history(3, &["a", "b"], None)),
            ("session.head", json!({"history_version":3})),
            ("session.head", json!({"history_version":4})),
            ("session.history", history(4, &["e", "f"], Some("stale"))),
            ("session.history", history(4, &["a", "c"], None)),
            ("session.head", json!({"history_version":4})),
            ("session.history", history(4, &["a", "b"], None)),
        ]);
        let baseline = revert_observation(&route, "c").await;
        assert_eq!(route.calls.lock().unwrap().len(), 3);
        observe_revert(&route, baseline).await;
        assert_eq!(
            *route.calls.lock().unwrap(),
            [
                "session.head",
                "session.history",
                "session.history",
                "session.head",
                "session.head",
                "session.history",
                "session.history",
                "session.head",
                "session.history"
            ]
        );
        assert!(route.replies.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn observation_expiry_returns_normally() {
        let route = Reads::new(vec![
            ("session.head", json!({"history_version":0})),
            ("session.history", history(0, &["a", "b"], None)),
        ]);
        let baseline = revert_observation(&route, "b").await;
        observe_revert_with_budget(&route, baseline, std::time::Duration::ZERO).await;
        assert!((2..=3).contains(&route.calls.lock().unwrap().len()));
    }

    #[tokio::test]
    async fn a_missing_baseline_cannot_trigger_a_repair_or_refuse_the_revert() {
        let route = Reads::new(vec![]);
        observe_revert(&route, None).await;
        assert!(route.calls.lock().unwrap().is_empty());
    }
}

#[cfg(test)]
mod read_grant_cache_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn an_oracle_asks_once_per_holder_and_keeps_its_grant_when_its_module_route_is_gone() {
        let root = tempfile::tempdir().unwrap();
        let holder = thalamus_harness_module::process_identity::read_identity(std::process::id())
            .unwrap()
            .unwrap();
        let grants = ReadGrants::default();
        let calls = AtomicUsize::new(0);
        let token = thalamus_holder::secret::random_hex(32);
        let runtime = || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
        };
        let first = runtime()
            .block_on(grants.get_with(root.path(), &holder, || async {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(json!({"holder":holder,"grant":{"endpoint":"http://127.0.0.1:1","token":token}}))
            }))
            .unwrap();
        let cached = runtime()
            .block_on(grants.get_with(root.path(), &holder, || async {
                calls.fetch_add(1, Ordering::SeqCst);
                Err(error("the module is away"))
            }))
            .unwrap();
        assert!(first.token == cached.token);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let mut replacement = holder.clone();
        replacement.start = format!("{}-replacement", replacement.start);
        runtime()
            .block_on(grants.get_with(root.path(), &replacement, || async {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(
                    json!({"holder":replacement,"grant":{"endpoint":"http://127.0.0.1:2",
                "token":thalamus_holder::secret::random_hex(32)}}),
                )
            }))
            .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }
}
